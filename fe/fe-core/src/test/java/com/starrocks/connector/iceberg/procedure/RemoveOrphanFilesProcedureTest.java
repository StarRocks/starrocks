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
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.hive.IcebergHiveCatalog;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.AlterTableOperationClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.InternalData;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RemoveOrphanFilesProcedureTest {

    public static final HdfsEnvironment HDFS_ENVIRONMENT = new HdfsEnvironment();

    private static final String TABLE_LOCATION = "s3://bucket/table";
    private static final String MANIFEST_LIST_LOCATION = "s3://bucket/table/metadata/snap-123-manifest-list.avro";

    @Test
    void testTableLocationEmptyThrows() {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn("");
        when(table.currentSnapshot()).thenReturn(snapshot);

        IcebergTableProcedureContext context = createContext(table);

        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                () -> procedure.execute(context, Collections.emptyMap()));

        assertTrue(ex.getMessage().contains("table location is empty"));
    }

    /**
     * An `older_than` in the future puts every existing file before the expiration cutoff, so the scan
     * deletes the data files a concurrent INSERT has already written but not yet committed. The committed
     * snapshot then references files that no longer exist and the table becomes unreadable, so such an
     * interval must be rejected before anything is scanned.
     */
    @Test
    void testFutureOlderThanThrows() {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createDatetime(LocalDateTime.now().plusYears(4)));

        IcebergTableProcedureContext context = createContext(table);

        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                () -> procedure.execute(context, args));

        assertTrue(ex.getMessage().contains(RemoveOrphanFilesProcedure.OLDER_THAN),
                "message should name the offending argument; got: " + ex.getMessage());
        assertTrue(ex.getMessage().contains("minimum retention"),
                "message should explain the minimum retention; got: " + ex.getMessage());
    }

    /**
     * A recent-but-past `older_than` is just as unsafe as a future one: an INSERT that started seconds ago
     * has its data files inside the window, so the retention interval - not just the sign of it - is what
     * has to be checked.
     */
    @Test
    void testOlderThanWithinMinRetentionThrows() {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createDatetime(LocalDateTime.now().minusMinutes(1)));

        IcebergTableProcedureContext context = createContext(table);

        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                () -> procedure.execute(context, args));

        assertTrue(ex.getMessage().contains("minimum retention"),
                "an interval of one minute must be rejected; got: " + ex.getMessage());
    }

    /**
     * The minimum has to stay well below the procedure's own 7 day default, the way Iceberg's Spark
     * procedure keeps a 24 hour minimum below its 3 day default. Two reasons: cleaning up orphans from a
     * failed load a couple of days ago is a legitimate operation that must not require a configuration
     * change, and a minimum equal to the default leaves the two on a knife edge - the default cutoff is
     * computed with its own timezone conversion, so it does not land exactly 7 days back.
     */
    @Test
    void testOlderThanTwoDaysAgoPassesValidation() {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createDatetime(LocalDateTime.now().minusDays(2)));

        IcebergTableProcedureContext context = createContext(table);

        Throwable t = assertThrows(Throwable.class, () -> procedure.execute(context, args));
        String msg = t.getMessage();
        assertFalse(msg != null && msg.contains("minimum retention"),
                "two days must be beyond the default minimum retention; got: " + msg);
    }

    @Test
    void testOlderThanBeyondMinRetentionPassesValidation() {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createDatetime(LocalDateTime.now().minusDays(30)));

        IcebergTableProcedureContext context = createContext(table);

        // Retention validation passes; any exception comes from later logic (metadata/filesystem).
        Throwable t = assertThrows(Throwable.class, () -> procedure.execute(context, args));
        String msg = t.getMessage();
        assertFalse(msg != null && msg.contains("minimum retention"),
                "30 days is beyond the minimum retention and must pass; got: " + msg);
    }

    /**
     * The configuration is parsed as a plain long, so a negative value is accepted by the config layer. A
     * negative minimum would turn the retention check into a window that reaches into the future and would
     * silently admit exactly the `older_than` values this guard exists to reject, so refuse to run instead.
     */
    @Test
    void testNegativeMinRetentionConfigThrows() {
        long savedMinRetention = Config.iceberg_remove_orphan_files_min_retention_seconds;
        Config.iceberg_remove_orphan_files_min_retention_seconds = -Duration.ofDays(1).getSeconds();
        try {
            RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
            Table table = Mockito.mock(Table.class);
            Snapshot snapshot = Mockito.mock(Snapshot.class);

            when(table.location()).thenReturn(TABLE_LOCATION);
            when(table.currentSnapshot()).thenReturn(snapshot);

            Map<String, ConstantOperator> args = new HashMap<>();
            args.put(RemoveOrphanFilesProcedure.OLDER_THAN,
                    ConstantOperator.createDatetime(LocalDateTime.now().plusHours(1)));

            IcebergTableProcedureContext context = createContext(table);

            StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                    () -> procedure.execute(context, args));

            assertTrue(ex.getMessage().contains("iceberg_remove_orphan_files_min_retention_seconds"),
                    "message should name the offending configuration; got: " + ex.getMessage());
            assertTrue(ex.getMessage().contains("negative"),
                    "message should say the configuration must not be negative; got: " + ex.getMessage());
        } finally {
            Config.iceberg_remove_orphan_files_min_retention_seconds = savedMinRetention;
        }
    }

    /**
     * The minimum retention bounds the explicit argument only. Omitting `older_than` keeps the procedure's
     * own 7 day default, so raising the configuration past that default must not break the default call.
     */
    @Test
    void testDefaultOlderThanIgnoresMinRetentionConfig() {
        long savedMinRetention = Config.iceberg_remove_orphan_files_min_retention_seconds;
        Config.iceberg_remove_orphan_files_min_retention_seconds = Duration.ofDays(3650).getSeconds();
        try {
            RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
            Table table = Mockito.mock(Table.class);
            Snapshot snapshot = Mockito.mock(Snapshot.class);

            when(table.location()).thenReturn(TABLE_LOCATION);
            when(table.currentSnapshot()).thenReturn(snapshot);

            IcebergTableProcedureContext context = createContext(table);

            Throwable t = assertThrows(Throwable.class, () -> procedure.execute(context, Collections.emptyMap()));
            String msg = t.getMessage();
            assertFalse(msg != null && msg.contains("minimum retention"),
                    "the default older_than must not be bounded by the configuration; got: " + msg);
        } finally {
            Config.iceberg_remove_orphan_files_min_retention_seconds = savedMinRetention;
        }
    }

    @Test
    void testLocationEmptyThrows() {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn("s3://bucket/table");
        when(table.currentSnapshot()).thenReturn(snapshot);

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.LOCATION, ConstantOperator.createVarchar(""));

        IcebergTableProcedureContext context = createContext(table);

        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                () -> procedure.execute(context, args));

        assertTrue(ex.getMessage().contains("invalid argument value"));
        assertTrue(ex.getMessage().contains(RemoveOrphanFilesProcedure.LOCATION));
        assertTrue(ex.getMessage().contains("expected non-empty string"));
    }

    @Test
    void testLocationNotSubdirOfTableThrows() {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn("s3://bucket/table");
        when(table.currentSnapshot()).thenReturn(snapshot);

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.LOCATION, ConstantOperator.createVarchar("s3://other/path"));

        IcebergTableProcedureContext context = createContext(table);

        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                () -> procedure.execute(context, args));

        assertTrue(ex.getMessage().contains("invalid argument value"));
        assertTrue(ex.getMessage().contains(RemoveOrphanFilesProcedure.LOCATION));
        assertTrue(ex.getMessage().contains("must be a subdirectory of"));
        assertTrue(ex.getMessage().contains("table location"));
        assertTrue(ex.getMessage().contains("s3://bucket/table"));
        assertTrue(ex.getMessage().contains("s3://other/path"));
    }

    @Test
    void testLocationSiblingPathRejected() {
        // location that shares prefix but is not a subdirectory (e.g. table2 vs table) must be rejected
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn("s3://bucket/table");
        when(table.currentSnapshot()).thenReturn(snapshot);

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.LOCATION, ConstantOperator.createVarchar("s3://bucket/table2"));

        IcebergTableProcedureContext context = createContext(table);

        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                () -> procedure.execute(context, args));

        assertTrue(ex.getMessage().contains("invalid argument value"));
        assertTrue(ex.getMessage().contains(RemoveOrphanFilesProcedure.LOCATION));
        assertTrue(ex.getMessage().contains("must be a subdirectory of"));
        assertTrue(ex.getMessage().contains("s3://bucket/table"));
        assertTrue(ex.getMessage().contains("s3://bucket/table2"));
    }

    @Test
    void testLocationValidSubdirPassesValidation() {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn("s3://bucket/table");
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.emptyList());

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.LOCATION, ConstantOperator.createVarchar("s3://bucket/table/data"));

        IcebergTableProcedureContext context = createContext(table);

        // Location validation passes; any exception comes from later logic (metadata/filesystem),
        // not from "expected non-empty string" or "must be a subdirectory".
        Throwable t = assertThrows(Throwable.class, () -> procedure.execute(context, args));
        String msg = t.getMessage();
        assertFalse(msg != null && (msg.contains("expected non-empty string") || msg.contains("must be a subdirectory")),
                "location validation should pass; got: " + msg);
    }

    @Test
    void testLocationEqualsTableLocationPassesValidation() {
        // When location exactly equals table location, validateAndResolveScanLocation returns early
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn("oss://bucket/table");
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.emptyList());

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.LOCATION, ConstantOperator.createVarchar("oss://bucket/table"));

        IcebergTableProcedureContext context = createContext(table);

        Throwable t = assertThrows(Throwable.class, () -> procedure.execute(context, args));
        String msg = t.getMessage();
        assertFalse(msg != null && (msg.contains("expected non-empty string") || msg.contains("must be a subdirectory")),
                "location equals table location should pass validation; got: " + msg);
    }

    @Test
    void testLocationWithTrailingSlashPassesValidation() {
        // Trailing slash in location is normalized (stripTrailingSlash); validation still passes
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn("s3://bucket/table");
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.emptyList());

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.LOCATION, ConstantOperator.createVarchar("s3://bucket/table/data/"));

        IcebergTableProcedureContext context = createContext(table);

        Throwable t = assertThrows(Throwable.class, () -> procedure.execute(context, args));
        String msg = t.getMessage();
        assertFalse(msg != null && (msg.contains("expected non-empty string") || msg.contains("must be a subdirectory")),
                "location with trailing slash should pass validation; got: " + msg);
    }

    @Test
    void testLocationDifferentSchemeThrows() {
        // Scheme must match (e.g. s3 vs oss)
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn("s3://bucket/table");
        when(table.currentSnapshot()).thenReturn(snapshot);

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.LOCATION, ConstantOperator.createVarchar("oss://bucket/table/data"));

        IcebergTableProcedureContext context = createContext(table);

        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                () -> procedure.execute(context, args));

        assertTrue(ex.getMessage().contains("invalid argument value"));
        assertTrue(ex.getMessage().contains(RemoveOrphanFilesProcedure.LOCATION));
        assertTrue(ex.getMessage().contains("must be a subdirectory of"));
    }

    @Test
    void testLocationDifferentAuthorityThrows() {
        // Authority (e.g. bucket) must match
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        Table table = Mockito.mock(Table.class);
        Snapshot snapshot = Mockito.mock(Snapshot.class);

        when(table.location()).thenReturn("s3://bucket-a/table");
        when(table.currentSnapshot()).thenReturn(snapshot);

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.LOCATION, ConstantOperator.createVarchar("s3://bucket-b/table/data"));

        IcebergTableProcedureContext context = createContext(table);

        StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                () -> procedure.execute(context, args));

        assertTrue(ex.getMessage().contains("invalid argument value"));
        assertTrue(ex.getMessage().contains(RemoveOrphanFilesProcedure.LOCATION));
        assertTrue(ex.getMessage().contains("must be a subdirectory of"));
    }

    /**
     * When snapshot has no manifest list (manifestListLocation is null), the procedure uses
     * the fallback path: readManifests returns CloseableIterable.withNoopClose(snapshot.allManifests(io)).
     * This test verifies that snapshot.allManifests(any()) is invoked, i.e. the fallback path is used.
     */
    @Test
    void testExecuteWithSnapshotsWithoutManifestListUsesAllManifestsFallback() throws Exception {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();

        Snapshot snapshot = Mockito.mock(Snapshot.class);
        when(snapshot.manifestListLocation()).thenReturn(null);
        when(snapshot.allManifests(any(FileIO.class))).thenReturn(Collections.emptyList());

        FileIO fileIO = Mockito.mock(FileIO.class);
        Table table = Mockito.mock(Table.class);
        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.singletonList(snapshot));
        when(table.io()).thenReturn(fileIO);

        try (MockedStatic<org.apache.iceberg.ReachableFileUtil> reachableUtil =
                        mockStatic(org.apache.iceberg.ReachableFileUtil.class);
                MockedStatic<FileSystem> fsStatic = mockStatic(FileSystem.class)) {

            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.metadataFileLocations(any(Table.class), eq(false)))
                    .thenReturn(Collections.emptySet());
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.statisticsFilesLocations(any(Table.class)))
                    .thenReturn(Collections.emptyList());

            FileSystem mockFs = Mockito.mock(FileSystem.class);
            RemoteIterator<LocatedFileStatus> emptyIterator = new RemoteIterator<LocatedFileStatus>() {
                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public LocatedFileStatus next() {
                    throw new java.util.NoSuchElementException();
                }
            };
            when(mockFs.listFiles(any(Path.class), eq(true))).thenReturn(emptyIterator);
            fsStatic.when(() -> FileSystem.get(any(), any())).thenReturn(mockFs);

            IcebergTableProcedureContext context = createContext(table);

            assertDoesNotThrow(() -> procedure.execute(context, Collections.emptyMap()));

            verify(snapshot).allManifests(any(FileIO.class));
        }
    }

    /**
     * When snapshot has a manifest list location, the procedure reads manifests from the AVRO file
     * via InternalData.read(...).build() instead of snapshot.allManifests(). This test mocks
     * InternalData.read() to return an empty iterable and verifies the AVRO path is taken
     * (allManifests is not called, and newInputFile(manifestListLocation) is called).
     */
    @Test
    @SuppressWarnings("unchecked")
    void testExecuteWithManifestListLocationReadsFromAvroPath() throws Exception {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();

        Snapshot snapshot = Mockito.mock(Snapshot.class);
        when(snapshot.manifestListLocation()).thenReturn(MANIFEST_LIST_LOCATION);

        InputFile mockInputFile = mock(InputFile.class);
        FileIO fileIO = mock(FileIO.class);
        when(fileIO.newInputFile(MANIFEST_LIST_LOCATION)).thenReturn(mockInputFile);

        InternalData.ReadBuilder mockBuilder = mock(InternalData.ReadBuilder.class);
        when(mockBuilder.setRootType(any(Class.class))).thenReturn(mockBuilder);
        when(mockBuilder.project(any(org.apache.iceberg.Schema.class))).thenReturn(mockBuilder);
        when(mockBuilder.reuseContainers()).thenReturn(mockBuilder);
        when(mockBuilder.build()).thenReturn(CloseableIterable.withNoopClose(Collections.emptyList()));

        Table table = mock(Table.class);
        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.singletonList(snapshot));
        when(table.io()).thenReturn(fileIO);

        try (MockedStatic<InternalData> internalDataMock = mockStatic(InternalData.class);
                MockedStatic<org.apache.iceberg.ReachableFileUtil> reachableUtil =
                        mockStatic(org.apache.iceberg.ReachableFileUtil.class);
                MockedStatic<FileSystem> fsStatic = mockStatic(FileSystem.class)) {

            internalDataMock.when(() -> InternalData.read(any(org.apache.iceberg.FileFormat.class), any(InputFile.class)))
                    .thenReturn(mockBuilder);

            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.metadataFileLocations(any(Table.class), eq(false)))
                    .thenReturn(Collections.emptySet());
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.statisticsFilesLocations(any(Table.class)))
                    .thenReturn(Collections.emptyList());

            FileSystem mockFs = mock(FileSystem.class);
            RemoteIterator<LocatedFileStatus> emptyIterator = new RemoteIterator<LocatedFileStatus>() {
                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public LocatedFileStatus next() {
                    throw new java.util.NoSuchElementException();
                }
            };
            when(mockFs.listFiles(any(Path.class), eq(true))).thenReturn(emptyIterator);
            fsStatic.when(() -> FileSystem.get(any(), any())).thenReturn(mockFs);

            IcebergTableProcedureContext context = createContext(table);

            assertDoesNotThrow(() -> procedure.execute(context, Collections.emptyMap()));

            verify(fileIO).newInputFile(MANIFEST_LIST_LOCATION);
            verify(snapshot, never()).allManifests(any(FileIO.class));
        }
    }

    /**
     * Covers: one snapshot with one manifest containing one content file;
     * procedure iterates manifests, adds manifest path, opens ManifestReader and adds content file location,
     * then calls metadataFileLocations and statisticsFilesLocations.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testExecuteWithManifestContainingContentFile_addsContentFileToValidNames() throws Exception {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        ManifestFile manifest = mock(ManifestFile.class);
        when(manifest.path()).thenReturn("s3://bucket/table/metadata/m1.avro");
        when(manifest.content()).thenReturn(ManifestContent.DATA);

        DataFile dataFile = mock(DataFile.class);
        when(dataFile.location()).thenReturn("s3://bucket/table/data/file.parquet");

        ManifestReader<DataFile> manifestReader = mock(ManifestReader.class);
        when(manifestReader.select(any())).thenReturn(manifestReader);
        when(manifestReader.iterator()).thenReturn(
                CloseableIterable.withNoopClose(Collections.singletonList(dataFile)).iterator());

        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.manifestListLocation()).thenReturn(null);
        when(snapshot.allManifests(any(FileIO.class))).thenReturn(Collections.singletonList(manifest));

        FileIO fileIO = mock(FileIO.class);
        Table table = mock(Table.class);
        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.singletonList(snapshot));
        when(table.io()).thenReturn(fileIO);

        try (MockedStatic<ManifestFiles> mfStatic = mockStatic(ManifestFiles.class);
                MockedStatic<org.apache.iceberg.ReachableFileUtil> reachableUtil =
                        mockStatic(org.apache.iceberg.ReachableFileUtil.class);
                MockedStatic<FileSystem> fsStatic = mockStatic(FileSystem.class)) {
            mfStatic.when(() -> ManifestFiles.read(any(ManifestFile.class), any(FileIO.class), anyMap()))
                    .thenReturn(manifestReader);

            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.metadataFileLocations(any(Table.class), eq(false)))
                    .thenReturn(Collections.emptySet());
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.statisticsFilesLocations(any(Table.class)))
                    .thenReturn(Collections.emptyList());

            FileSystem mockFs = mock(FileSystem.class);
            RemoteIterator<LocatedFileStatus> emptyIterator = new RemoteIterator<LocatedFileStatus>() {
                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public LocatedFileStatus next() {
                    throw new java.util.NoSuchElementException();
                }
            };
            when(mockFs.listFiles(any(Path.class), eq(true))).thenReturn(emptyIterator);
            fsStatic.when(() -> FileSystem.get(any(), any())).thenReturn(mockFs);

            IcebergTableProcedureContext context = createContext(table);
            assertDoesNotThrow(() -> procedure.execute(context, Collections.emptyMap()));
        }
    }

    /**
     * Covers: a DELETE manifest is opened via readDeleteManifest (the DELETES branch of
     * readerForManifest) and its content file locations are added to the valid file names.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testExecuteWithDeleteManifestContainingContentFile_addsContentFileToValidNames() throws Exception {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        ManifestFile manifest = mock(ManifestFile.class);
        when(manifest.path()).thenReturn("s3://bucket/table/metadata/m-del.avro");
        when(manifest.content()).thenReturn(ManifestContent.DELETES);

        DeleteFile deleteFile = mock(DeleteFile.class);
        when(deleteFile.location()).thenReturn("s3://bucket/table/data/delete-file.parquet");

        ManifestReader<DeleteFile> manifestReader = mock(ManifestReader.class);
        when(manifestReader.select(any())).thenReturn(manifestReader);
        when(manifestReader.iterator()).thenReturn(
                CloseableIterable.withNoopClose(Collections.singletonList(deleteFile)).iterator());

        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.manifestListLocation()).thenReturn(null);
        when(snapshot.allManifests(any(FileIO.class))).thenReturn(Collections.singletonList(manifest));

        FileIO fileIO = mock(FileIO.class);
        Table table = mock(Table.class);
        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.singletonList(snapshot));
        when(table.io()).thenReturn(fileIO);

        try (MockedStatic<ManifestFiles> mfStatic = mockStatic(ManifestFiles.class);
                MockedStatic<org.apache.iceberg.ReachableFileUtil> reachableUtil =
                        mockStatic(org.apache.iceberg.ReachableFileUtil.class);
                MockedStatic<FileSystem> fsStatic = mockStatic(FileSystem.class)) {
            mfStatic.when(() -> ManifestFiles.readDeleteManifest(any(ManifestFile.class), any(FileIO.class), any()))
                    .thenReturn(manifestReader);

            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.metadataFileLocations(any(Table.class), eq(false)))
                    .thenReturn(Collections.emptySet());
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.statisticsFilesLocations(any(Table.class)))
                    .thenReturn(Collections.emptyList());

            FileSystem mockFs = mock(FileSystem.class);
            RemoteIterator<LocatedFileStatus> emptyIterator = new RemoteIterator<LocatedFileStatus>() {
                @Override
                public boolean hasNext() {
                    return false;
                }

                @Override
                public LocatedFileStatus next() {
                    throw new java.util.NoSuchElementException();
                }
            };
            when(mockFs.listFiles(any(Path.class), eq(true))).thenReturn(emptyIterator);
            fsStatic.when(() -> FileSystem.get(any(), any())).thenReturn(mockFs);

            IcebergTableProcedureContext context = createContext(table);
            assertDoesNotThrow(() -> procedure.execute(context, Collections.emptyMap()));
        }
    }

    /**
     * Covers: when ManifestReader throws IOException on close(), procedure throws
     * StarRocksConnectorException with "Unable to list manifest file content from".
     */
    @Test
    @SuppressWarnings("unchecked")
    void testExecuteWhenManifestReaderThrows_throwsUnableToListManifestContent() throws Exception {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        String manifestPath = "s3://bucket/table/metadata/m1.avro";
        ManifestFile manifest = mock(ManifestFile.class);
        when(manifest.path()).thenReturn(manifestPath);
        when(manifest.content()).thenReturn(ManifestContent.DATA);

        ManifestReader<DataFile> manifestReader = mock(ManifestReader.class);
        when(manifestReader.select(any())).thenReturn(manifestReader);
        when(manifestReader.iterator()).thenReturn(
                CloseableIterable.withNoopClose(Collections.<DataFile>emptyList()).iterator());
        doThrow(new IOException("simulated read failure")).when(manifestReader).close();

        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.manifestListLocation()).thenReturn(null);
        when(snapshot.allManifests(any(FileIO.class))).thenReturn(Collections.singletonList(manifest));

        FileIO fileIO = mock(FileIO.class);
        Table table = mock(Table.class);
        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.singletonList(snapshot));
        when(table.io()).thenReturn(fileIO);

        try (MockedStatic<ManifestFiles> mfStatic = mockStatic(ManifestFiles.class)) {
            mfStatic.when(() -> ManifestFiles.read(any(ManifestFile.class), any(FileIO.class), anyMap()))
                    .thenReturn(manifestReader);

            IcebergTableProcedureContext context = createContext(table);

            StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                    () -> procedure.execute(context, Collections.emptyMap()));

            assertTrue(ex.getMessage().contains("Unable to list manifest file content from"));
            assertTrue(ex.getMessage().contains(manifestPath));
        }
    }

    /**
     * Covers: when reading manifests (AVRO path) throws IOException on close,
     * procedure throws StarRocksConnectorException with "Unable to read manifests for snapshot".
     */
    @Test
    @SuppressWarnings("unchecked")
    void testExecuteWhenReadManifestsThrowsOnClose_throwsUnableToReadManifests() throws Exception {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        long snapshotId = 12345L;
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.snapshotId()).thenReturn(snapshotId);
        when(snapshot.manifestListLocation()).thenReturn(MANIFEST_LIST_LOCATION);

        CloseableIterable<ManifestFile> empty = CloseableIterable.withNoopClose(Collections.<ManifestFile>emptyList());
        CloseableIterable<ManifestFile> iterableThatThrowsOnClose = new CloseableIterable<ManifestFile>() {
            @Override
            public void close() throws IOException {
                throw new IOException("simulated close failure");
            }

            @Override
            public CloseableIterator<ManifestFile> iterator() {
                return empty.iterator();
            }
        };

        InternalData.ReadBuilder mockBuilder = mock(InternalData.ReadBuilder.class);
        when(mockBuilder.setRootType(any(Class.class))).thenReturn(mockBuilder);
        when(mockBuilder.project(any(org.apache.iceberg.Schema.class))).thenReturn(mockBuilder);
        when(mockBuilder.reuseContainers()).thenReturn(mockBuilder);
        doReturn(iterableThatThrowsOnClose).when(mockBuilder).build();

        InputFile mockInputFile = mock(InputFile.class);
        FileIO fileIO = mock(FileIO.class);
        when(fileIO.newInputFile(MANIFEST_LIST_LOCATION)).thenReturn(mockInputFile);

        Table table = mock(Table.class);
        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.singletonList(snapshot));
        when(table.io()).thenReturn(fileIO);

        try (MockedStatic<InternalData> internalDataMock = mockStatic(InternalData.class)) {
            internalDataMock.when(() -> InternalData.read(any(org.apache.iceberg.FileFormat.class), any(InputFile.class)))
                    .thenReturn(mockBuilder);

            IcebergTableProcedureContext context = createContext(table);

            StarRocksConnectorException ex = assertThrows(StarRocksConnectorException.class,
                    () -> procedure.execute(context, Collections.emptyMap()));

            assertTrue(ex.getMessage().contains("Unable to read manifests for snapshot"));
            assertTrue(ex.getMessage().contains(String.valueOf(snapshotId)));
        }
    }

    @Test
    void testScanSkipsHiddenPathsAndDeletesOnlyOldUnreferencedFiles() throws Exception {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        String tableLocation = "abfs://workspace@onelake.dfs.fabric.microsoft.com/lakehouse/Tables/ns/t";
        long recentModificationTime = System.currentTimeMillis();
        List<String> filePaths = List.of(
                tableLocation + "/_delta_log/00000000000000000000.crc",
                tableLocation + "/.metadata/old.json",
                tableLocation + "/data/nested/_hidden/old.parquet",
                tableLocation + "/data/nested/.hidden/old.parquet",
                tableLocation + "/data/orphan.parquet",
                tableLocation + "/metadata/orphan-metadata.avro",
                tableLocation + "/data/recent.parquet",
                tableLocation + "/data/referenced.parquet",
                tableLocation + "/metadata/referenced.avro");

        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.manifestListLocation()).thenReturn(null);
        ManifestFile manifest = mock(ManifestFile.class);
        when(manifest.path()).thenReturn(tableLocation + "/metadata/manifest.avro");
        when(manifest.content()).thenReturn(ManifestContent.DATA);
        when(snapshot.allManifests(any(FileIO.class))).thenReturn(Collections.singletonList(manifest));
        DataFile dataFile = mock(DataFile.class);
        when(dataFile.location()).thenReturn(tableLocation + "/data/referenced.parquet");
        ManifestReader<DataFile> manifestReader = mock(ManifestReader.class);
        when(manifestReader.select(any())).thenReturn(manifestReader);
        when(manifestReader.iterator()).thenReturn(
                CloseableIterable.withNoopClose(Collections.singletonList(dataFile)).iterator());

        FileIO fileIO = mock(FileIO.class);
        Table table = mock(Table.class);
        when(table.location()).thenReturn(tableLocation);
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.singletonList(snapshot));
        when(table.io()).thenReturn(fileIO);
        when(table.specs()).thenReturn(Collections.emptyMap());

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createDatetime(LocalDateTime.now().minusDays(2)));

        try (MockedStatic<ManifestFiles> manifestFiles = mockStatic(ManifestFiles.class);
                MockedStatic<org.apache.iceberg.ReachableFileUtil> reachableUtil =
                        mockStatic(org.apache.iceberg.ReachableFileUtil.class);
                MockedStatic<FileSystem> fsStatic = mockStatic(FileSystem.class)) {
            manifestFiles.when(() -> ManifestFiles.read(any(ManifestFile.class), any(FileIO.class), anyMap()))
                    .thenReturn(manifestReader);
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.metadataFileLocations(
                    any(Table.class), eq(false)))
                    .thenReturn(Collections.singleton(tableLocation + "/metadata/referenced.avro"));
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.statisticsFilesLocations(any(Table.class)))
                    .thenReturn(Collections.emptyList());

            FileSystem mockFs = mock(FileSystem.class);
            when(mockFs.makeQualified(any(Path.class))).thenAnswer(invocation -> invocation.getArgument(0));
            List<LocatedFileStatus> entries = List.of(
                    createLocatedFile(mockFs, filePaths.get(0), 0L),
                    createLocatedFile(mockFs, filePaths.get(1), 0L),
                    createLocatedFile(mockFs, filePaths.get(2), 0L),
                    createLocatedFile(mockFs, filePaths.get(3), 0L),
                    createLocatedFile(mockFs, filePaths.get(4), 0L),
                    createLocatedFile(mockFs, filePaths.get(5), 0L),
                    createLocatedFile(mockFs, filePaths.get(6), recentModificationTime),
                    createLocatedFile(mockFs, filePaths.get(7), 0L),
                    createLocatedFile(mockFs, filePaths.get(8), 0L));
            Iterator<LocatedFileStatus> iterator = entries.iterator();
            when(mockFs.listFiles(any(Path.class), eq(true))).thenReturn(new RemoteIterator<LocatedFileStatus>() {
                @Override
                public boolean hasNext() {
                    return iterator.hasNext();
                }

                @Override
                public LocatedFileStatus next() {
                    return iterator.next();
                }
            });
            fsStatic.when(() -> FileSystem.get(any(), any())).thenReturn(mockFs);

            procedure.execute(createContext(table), args);

            verify(mockFs).delete(new Path(filePaths.get(4)), false);
            verify(mockFs).delete(new Path(filePaths.get(5)), false);
            verify(mockFs, never()).delete(new Path(filePaths.get(0)), false);
            verify(mockFs, never()).delete(new Path(filePaths.get(1)), false);
            verify(mockFs, never()).delete(new Path(filePaths.get(2)), false);
            verify(mockFs, never()).delete(new Path(filePaths.get(3)), false);
            verify(mockFs, never()).delete(new Path(filePaths.get(6)), false);
            verify(mockFs, never()).delete(new Path(filePaths.get(7)), false);
            verify(mockFs, never()).delete(new Path(filePaths.get(8)), false);
        }
    }

    @Test
    void testScanPreservesHiddenPartitionNamedFileAndDeletesOrphanInPartitionDirectory() throws Exception {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        String tableLocation = "abfs://workspace@onelake.dfs.fabric.microsoft.com/lakehouse/Tables/ns/t";
        String partitionNamedFile = tableLocation + "/data/_p=staging";
        String partitionFile = tableLocation + "/data/_p=other/part-001.parquet";

        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.manifestListLocation()).thenReturn(null);
        when(snapshot.allManifests(any(FileIO.class))).thenReturn(Collections.emptyList());

        PartitionField partitionField = mock(PartitionField.class);
        when(partitionField.name()).thenReturn("_p");
        PartitionSpec spec = mock(PartitionSpec.class);
        when(spec.fields()).thenReturn(Collections.singletonList(partitionField));

        Table table = mock(Table.class);
        when(table.location()).thenReturn(tableLocation);
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.singletonList(snapshot));
        FileIO fileIO = mock(FileIO.class);
        when(table.io()).thenReturn(fileIO);
        when(table.specs()).thenReturn(Collections.singletonMap(0, spec));

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createDatetime(LocalDateTime.now().minusDays(2)));

        try (MockedStatic<org.apache.iceberg.ReachableFileUtil> reachableUtil =
                        mockStatic(org.apache.iceberg.ReachableFileUtil.class);
                MockedStatic<FileSystem> fsStatic = mockStatic(FileSystem.class)) {
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.metadataFileLocations(
                    any(Table.class), eq(false))).thenReturn(Collections.emptySet());
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.statisticsFilesLocations(any(Table.class)))
                    .thenReturn(Collections.emptyList());

            FileSystem mockFs = mock(FileSystem.class);
            when(mockFs.makeQualified(any(Path.class))).thenAnswer(invocation -> invocation.getArgument(0));
            List<LocatedFileStatus> entries = List.of(
                    createLocatedFile(mockFs, partitionNamedFile, 0L),
                    createLocatedFile(mockFs, partitionFile, 0L));
            Iterator<LocatedFileStatus> iterator = entries.iterator();
            when(mockFs.listFiles(any(Path.class), eq(true))).thenReturn(new RemoteIterator<LocatedFileStatus>() {
                @Override
                public boolean hasNext() {
                    return iterator.hasNext();
                }

                @Override
                public LocatedFileStatus next() {
                    return iterator.next();
                }
            });
            fsStatic.when(() -> FileSystem.get(any(), any())).thenReturn(mockFs);

            procedure.execute(createContext(table), args);

            verify(mockFs, never()).delete(new Path(partitionNamedFile), false);
            verify(mockFs).delete(new Path(partitionFile), false);
        }
    }

    @Test
    void testScanLocationUnderHiddenDirectoryIsPreserved() throws Exception {
        RemoveOrphanFilesProcedure procedure = RemoveOrphanFilesProcedure.getInstance();
        String tableLocation = "abfs://workspace@onelake.dfs.fabric.microsoft.com/lakehouse/Tables/ns/t";
        String hiddenLocation = tableLocation + "/_delta_log";
        String hiddenFile = hiddenLocation + "/old-log-file";

        Snapshot snapshot = mock(Snapshot.class);
        Table table = mock(Table.class);
        when(table.location()).thenReturn(tableLocation);
        when(table.currentSnapshot()).thenReturn(snapshot);
        when(table.snapshots()).thenReturn(Collections.emptyList());
        when(table.specs()).thenReturn(Collections.emptyMap());

        Map<String, ConstantOperator> args = new HashMap<>();
        args.put(RemoveOrphanFilesProcedure.OLDER_THAN,
                ConstantOperator.createDatetime(LocalDateTime.now().minusDays(2)));
        args.put(RemoveOrphanFilesProcedure.LOCATION, ConstantOperator.createVarchar(hiddenLocation));

        try (MockedStatic<org.apache.iceberg.ReachableFileUtil> reachableUtil =
                        mockStatic(org.apache.iceberg.ReachableFileUtil.class);
                MockedStatic<FileSystem> fsStatic = mockStatic(FileSystem.class)) {
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.metadataFileLocations(
                    any(Table.class), eq(false))).thenReturn(Collections.emptySet());
            reachableUtil.when(() -> org.apache.iceberg.ReachableFileUtil.statisticsFilesLocations(any(Table.class)))
                    .thenReturn(Collections.emptyList());

            FileSystem mockFs = mock(FileSystem.class);
            when(mockFs.makeQualified(any(Path.class))).thenAnswer(invocation -> invocation.getArgument(0));
            List<LocatedFileStatus> entries = List.of(createLocatedFile(mockFs, hiddenFile, 0L));
            Iterator<LocatedFileStatus> iterator = entries.iterator();
            when(mockFs.listFiles(any(Path.class), eq(true))).thenReturn(new RemoteIterator<LocatedFileStatus>() {
                @Override
                public boolean hasNext() {
                    return iterator.hasNext();
                }

                @Override
                public LocatedFileStatus next() {
                    return iterator.next();
                }
            });
            fsStatic.when(() -> FileSystem.get(any(), any())).thenReturn(mockFs);

            procedure.execute(createContext(table), args);

            verify(mockFs, never()).getFileStatus(new Path(hiddenFile));
            verify(mockFs, never()).delete(new Path(hiddenFile), false);
        }
    }

    private LocatedFileStatus createLocatedFile(FileSystem fileSystem, String filePath, long modificationTime)
            throws IOException {
        Path path = new Path(filePath);
        LocatedFileStatus entry = mock(LocatedFileStatus.class);
        when(entry.getPath()).thenReturn(path);
        FileStatus status = mock(FileStatus.class);
        when(status.getModificationTime()).thenReturn(modificationTime);
        when(fileSystem.getFileStatus(path)).thenReturn(status);
        return entry;
    }

    private IcebergTableProcedureContext createContext(Table table) {
        IcebergHiveCatalog catalog = Mockito.mock(IcebergHiveCatalog.class);
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        AlterTableStmt stmt = Mockito.mock(AlterTableStmt.class);
        AlterTableOperationClause clause = Mockito.mock(AlterTableOperationClause.class);
        return new IcebergTableProcedureContext(catalog, table, ctx, null, HDFS_ENVIRONMENT, stmt, clause);
    }
}