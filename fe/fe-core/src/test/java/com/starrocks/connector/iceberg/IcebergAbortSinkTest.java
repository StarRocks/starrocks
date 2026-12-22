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

import com.starrocks.catalog.IcebergTable;
import com.starrocks.thrift.TIcebergDataFile;
import com.starrocks.thrift.TSinkCommitInfo;
import org.apache.iceberg.io.FileIO;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IcebergAbortSinkTest {

    private static TSinkCommitInfo fileInfo(String path) {
        TSinkCommitInfo info = new TSinkCommitInfo();
        info.setIceberg_data_file(new TIcebergDataFile().setPath(path));
        return info;
    }

    private static IcebergTable tableWith(FileIO io) {
        IcebergTable table = mock(IcebergTable.class);
        org.apache.iceberg.Table nativeTable = mock(org.apache.iceberg.Table.class);
        when(nativeTable.io()).thenReturn(io);
        when(table.getNativeTable()).thenReturn(nativeTable);
        return table;
    }

    private static IcebergMetadata metadataWith(FileIO io) {
        IcebergMetadata metadata = mock(IcebergMetadata.class);
        doCallRealMethod().when(metadata).abortSink(anyString(), anyString(), anyList());
        doCallRealMethod().when(metadata).abortSink(any(), anyString(), anyString(), anyList());
        IcebergTable table = tableWith(io);
        when(metadata.getTable(any(), eq("db"), eq("t"))).thenReturn(table);
        return metadata;
    }

    @Test
    public void testAbortDeletesEveryWrittenFileOnce() {
        FileIO io = mock(FileIO.class);
        // Two deletion vectors in one Puffin file report the same path
        metadataWith(io).abortSink("db", "t", List.of(fileInfo("/d/a.parquet"), fileInfo("/d/dv.puffin"),
                fileInfo("/d/dv.puffin"), new TSinkCommitInfo()));

        verify(io).deleteFile("/d/a.parquet");
        verify(io, times(1)).deleteFile("/d/dv.puffin");
    }

    @Test
    public void testAbortKeepsDeletingAfterOneFailure() {
        FileIO io = mock(FileIO.class);
        doThrow(new RuntimeException("io")).when(io).deleteFile("/d/a.parquet");

        metadataWith(io).abortSink("db", "t", List.of(fileInfo("/d/a.parquet"), fileInfo("/d/b.parquet")));

        verify(io).deleteFile("/d/b.parquet");
    }

    @Test
    public void testAbortWithoutFilesLoadsNoTable() {
        FileIO io = mock(FileIO.class);
        IcebergMetadata metadata = metadataWith(io);
        metadata.abortSink("db", "t", List.of(new TSinkCommitInfo()));

        verify(metadata, never()).getTable(any(), anyString(), anyString());
        verify(io, never()).deleteFile(anyString());
    }

    @Test
    public void testAbortUsesTheWrittenTableWithoutLookup() {
        // The name may no longer resolve to the table the statement wrote
        FileIO io = mock(FileIO.class);
        IcebergMetadata metadata = metadataWith(mock(FileIO.class));
        metadata.abortSink(tableWith(io), "db", "t", List.of(fileInfo("/d/a.parquet")));

        verify(io).deleteFile("/d/a.parquet");
        verify(metadata, never()).getTable(any(), anyString(), anyString());
    }
}
