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

import org.apache.iceberg.DeleteFile;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DeleteFileWrapperTest {
    @Test
    public void testPreservesDuplicateManifestEntries() {
        // A retried commit can put the same position-delete file in two live manifest entries.
        DeleteFileWrapper first = wrap("/deletes.parquet", 0L, null);
        DeleteFileWrapper second = wrap("/deletes.parquet", 1L, null);
        assertEquals(2, new HashSet<>(List.of(first, second)).size());
    }

    @Test
    public void testDistinguishesBlobsWithoutManifestPosition() {
        DeleteFileWrapper first = wrap("/shared.puffin", null, 4L);
        DeleteFileWrapper second = wrap("/shared.puffin", null, 44L);
        assertEquals(2, new HashSet<>(List.of(first, second)).size());
    }

    @Test
    public void testEqualIdentityUsesStringPath() {
        DeleteFileWrapper first = wrap("/shared.puffin", 1L, 4L);
        DeleteFileWrapper second = wrap(new StringBuilder("/shared.puffin"), 1L, 4L);
        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());
        assertEquals(1, new HashSet<>(List.of(first, second)).size());
    }

    @Test
    public void testEqualPositionDeletesWithoutManifestPosition() {
        DeleteFileWrapper first = wrap("/deletes.parquet", null, null);
        DeleteFileWrapper second = wrap("/deletes.parquet", null, null);
        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());
    }

    private static DeleteFileWrapper wrap(CharSequence path, Long position, Long offset) {
        DeleteFile file = mock(DeleteFile.class);
        when(file.path()).thenReturn(path);
        when(file.pos()).thenReturn(position);
        when(file.contentOffset()).thenReturn(offset);
        return DeleteFileWrapper.wrap(file);
    }
}
