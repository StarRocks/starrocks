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

import com.starrocks.analysis.TableName;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.ast.AlterTableOperationClause;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.parser.NodePosition;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IcebergAlterTableExecutorRemoveOrphanFilesTest {

    private static final String TABLE_LOCATION =
            "abfs://workspace@onelake.dfs.fabric.microsoft.com/lakehouse/Tables/ns/t";

    @Test
    public void testScanSkipsHiddenPathsAndDeletesOnlyOldUnreferencedFiles() throws Exception {
        long recentModificationTime = System.currentTimeMillis();
        List<String> filePaths = List.of(
                TABLE_LOCATION + "/_delta_log/00000000000000000000.crc",
                TABLE_LOCATION + "/.metadata/old.json",
                TABLE_LOCATION + "/data/nested/_hidden/old.parquet",
                TABLE_LOCATION + "/data/nested/.hidden/old.parquet",
                TABLE_LOCATION + "/data/orphan.parquet",
                TABLE_LOCATION + "/metadata/orphan-metadata.avro",
                TABLE_LOCATION + "/data/recent.parquet",
                TABLE_LOCATION + "/data/referenced.parquet",
                TABLE_LOCATION + "/metadata/referenced.avro");

        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.manifestListLocation()).thenReturn(null);
        ManifestFile manifest = mock(ManifestFile.class);
        when(manifest.path()).thenReturn(TABLE_LOCATION + "/metadata/manifest.avro");
        when(manifest.content()).thenReturn(ManifestContent.DATA);
        when(snapshot.allManifests(any(FileIO.class))).thenReturn(Collections.singletonList(manifest));
        DataFile dataFile = mock(DataFile.class);
        when(dataFile.location()).thenReturn(TABLE_LOCATION + "/data/referenced.parquet");
        ManifestReader<DataFile> manifestReader = mock(ManifestReader.class);
        when(manifestReader.iterator()).thenReturn(
                CloseableIterable.withNoopClose(Collections.singletonList(dataFile)).iterator());

        Table table = mockTable(Collections.singletonList(snapshot), snapshot);
        when(table.specs()).thenReturn(Collections.emptyMap());

        try (MockedStatic<ManifestFiles> manifestFiles = mockStatic(ManifestFiles.class);
                MockedStatic<ReachableFileUtil> reachableUtil = mockStatic(ReachableFileUtil.class);
                MockedStatic<FileSystem> fsStatic = mockStatic(FileSystem.class)) {
            manifestFiles.when(() -> ManifestFiles.read(any(ManifestFile.class), any(FileIO.class)))
                    .thenReturn(manifestReader);
            reachableUtil.when(() -> ReachableFileUtil.metadataFileLocations(any(Table.class), eq(false)))
                    .thenReturn(Collections.singleton(TABLE_LOCATION + "/metadata/referenced.avro"));
            reachableUtil.when(() -> ReachableFileUtil.statisticsFilesLocations(any(Table.class)))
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
            stubListFiles(mockFs, entries);
            fsStatic.when(() -> FileSystem.get(any(), any())).thenReturn(mockFs);

            newExecutor(table).execute();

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
    public void testScanPreservesHiddenPartitionNamedFileAndDeletesOrphanInPartitionDirectory() throws Exception {
        String partitionNamedFile = TABLE_LOCATION + "/data/_p=staging";
        String partitionFile = TABLE_LOCATION + "/data/_p=other/part-001.parquet";

        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.manifestListLocation()).thenReturn(null);
        when(snapshot.allManifests(any(FileIO.class))).thenReturn(Collections.emptyList());

        PartitionField partitionField = mock(PartitionField.class);
        when(partitionField.name()).thenReturn("_p");
        PartitionSpec spec = mock(PartitionSpec.class);
        when(spec.fields()).thenReturn(Collections.singletonList(partitionField));

        Table table = mockTable(Collections.singletonList(snapshot), snapshot);
        when(table.specs()).thenReturn(Collections.singletonMap(0, spec));

        try (MockedStatic<ReachableFileUtil> reachableUtil = mockStatic(ReachableFileUtil.class);
                MockedStatic<FileSystem> fsStatic = mockStatic(FileSystem.class)) {
            reachableUtil.when(() -> ReachableFileUtil.metadataFileLocations(any(Table.class), eq(false)))
                    .thenReturn(Collections.emptySet());
            reachableUtil.when(() -> ReachableFileUtil.statisticsFilesLocations(any(Table.class)))
                    .thenReturn(Collections.emptyList());

            FileSystem mockFs = mock(FileSystem.class);
            when(mockFs.makeQualified(any(Path.class))).thenAnswer(invocation -> invocation.getArgument(0));
            stubListFiles(mockFs, List.of(
                    createLocatedFile(mockFs, partitionNamedFile, 0L),
                    createLocatedFile(mockFs, partitionFile, 0L)));
            fsStatic.when(() -> FileSystem.get(any(), any())).thenReturn(mockFs);

            newExecutor(table).execute();

            verify(mockFs, never()).delete(new Path(partitionNamedFile), false);
            verify(mockFs).delete(new Path(partitionFile), false);
        }
    }

    private static Table mockTable(List<Snapshot> snapshots, Snapshot currentSnapshot) {
        Table table = mock(Table.class);
        when(table.location()).thenReturn(TABLE_LOCATION);
        when(table.currentSnapshot()).thenReturn(currentSnapshot);
        when(table.snapshots()).thenReturn(snapshots);
        when(table.io()).thenReturn(mock(FileIO.class));
        when(table.newTransaction()).thenReturn(mock(Transaction.class));
        return table;
    }

    private static IcebergAlterTableExecutor newExecutor(Table table) {
        AlterTableOperationClause clause = new AlterTableOperationClause(NodePosition.ZERO,
                IcebergTableOperation.REMOVE_ORPHAN_FILES.toString(), List.of(), null);
        clause.setArgs(List.of(ConstantOperator.createDatetime(LocalDateTime.now().minusDays(2))));
        AlterTableStmt stmt = new AlterTableStmt(new TableName("iceberg_catalog", "db", "t"), List.of(clause));
        HdfsEnvironment hdfsEnvironment = mock(HdfsEnvironment.class);
        when(hdfsEnvironment.getConfiguration()).thenReturn(new Configuration());
        return new IcebergAlterTableExecutor(stmt, table, mock(IcebergCatalog.class),
                mock(ConnectContext.class), hdfsEnvironment);
    }

    private static void stubListFiles(FileSystem fileSystem, List<LocatedFileStatus> entries) throws IOException {
        Iterator<LocatedFileStatus> iterator = entries.iterator();
        when(fileSystem.listFiles(any(Path.class), eq(true))).thenReturn(new RemoteIterator<LocatedFileStatus>() {
            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public LocatedFileStatus next() {
                return iterator.next();
            }
        });
    }

    private static LocatedFileStatus createLocatedFile(FileSystem fileSystem, String filePath, long modificationTime)
            throws IOException {
        Path path = new Path(filePath);
        LocatedFileStatus entry = mock(LocatedFileStatus.class);
        when(entry.getPath()).thenReturn(path);
        FileStatus status = mock(FileStatus.class);
        when(status.getModificationTime()).thenReturn(modificationTime);
        when(fileSystem.getFileStatus(path)).thenReturn(status);
        return entry;
    }
}
