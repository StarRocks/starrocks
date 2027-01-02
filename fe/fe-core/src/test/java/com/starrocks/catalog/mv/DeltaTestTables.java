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

package com.starrocks.catalog.mv;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.connector.metastore.MetastoreTable;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.actions.Metadata;
import org.mockito.Mockito;

import java.util.List;

/**
 * Delta Lake tables for the external base table change detection tests, backed by a mocked Delta snapshot.
 */
final class DeltaTestTables {

    static final String CATALOG = "delta_catalog";

    private DeltaTestTables() {
    }

    /**
     * A table whose identifier is {@code tableName:uuid}. The fingerprint cache is keyed by catalog, database,
     * identifier and version, so tests that need different schemas must not reuse all four.
     */
    static DeltaLakeTable deltaTable(String dbName, String tableName, String uuid, long version, List<Column> schema) {
        SnapshotImpl snapshot = Mockito.mock(SnapshotImpl.class);
        Metadata metadata = Mockito.mock(Metadata.class);
        Mockito.when(snapshot.getMetadata()).thenReturn(metadata);
        Mockito.when(snapshot.getVersion()).thenReturn(version);
        Mockito.when(metadata.getId()).thenReturn(uuid);
        return new DeltaLakeTable(2L, CATALOG, dbName, tableName, Lists.newArrayList(schema), Lists.newArrayList(),
                snapshot, Mockito.mock(Engine.class), new MetastoreTable(dbName, tableName, "s3://bucket/" + tableName, 0L));
    }
}
