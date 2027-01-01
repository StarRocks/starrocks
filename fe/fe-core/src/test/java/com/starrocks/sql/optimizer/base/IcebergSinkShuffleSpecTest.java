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

package com.starrocks.sql.optimizer.base;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Table;
import com.starrocks.connector.ConnectorSinkShuffleMode;
import com.starrocks.qe.SessionVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.sql.InsertPartitionEstimator;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.system.SystemInfoService;
import com.starrocks.type.IntegerType;
import mockit.Mock;
import mockit.MockUp;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

public class IcebergSinkShuffleSpecTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "k", Types.IntegerType.get()),
            Types.NestedField.optional(2, "p", Types.IntegerType.get()));
    private static final SortOrder SORTED = SortOrder.builderFor(SCHEMA).asc("k").build();
    private static final Map<String, String> RANGE = Map.of("write.distribution-mode", "range");

    private int workers = 3;
    private long partitions = 2;

    @BeforeEach
    public void setUp() {
        SystemInfoService clusterInfo = Mockito.mock(SystemInfoService.class);
        Mockito.when(clusterInfo.getAliveBackendNumber()).thenAnswer(i -> workers);
        NodeMgr nodeMgr = Mockito.mock(NodeMgr.class);
        Mockito.when(nodeMgr.getClusterInfo()).thenReturn(clusterInfo);
        GlobalStateMgr globalStateMgr = Mockito.mock(GlobalStateMgr.class);
        Mockito.when(globalStateMgr.getNodeMgr()).thenReturn(nodeMgr);
        new MockUp<GlobalStateMgr>() {
            @Mock
            public GlobalStateMgr getCurrentState() {
                return globalStateMgr;
            }
        };
        new MockUp<InsertPartitionEstimator>() {
            @Mock
            public long estimatePartitionCountForInsert(InsertStmt insertStmt, Table table) {
                return partitions;
            }
        };
    }

    private static SessionVariable enabled() {
        SessionVariable sv = new SessionVariable();
        sv.setEnableIcebergWriteDistributionMode(true);
        return sv;
    }

    private static void apply(SessionVariable sv, Map<String, String> properties, SortOrder sortOrder,
                              boolean partitioned, boolean hasLimit) {
        org.apache.iceberg.Table nativeTable = Mockito.mock(org.apache.iceberg.Table.class);
        Mockito.when(nativeTable.properties()).thenReturn(properties);
        Mockito.when(nativeTable.sortOrder()).thenReturn(sortOrder);
        IcebergTable table = Mockito.mock(IcebergTable.class);
        Mockito.when(table.getNativeTable()).thenReturn(nativeTable);
        Mockito.when(table.getPartitionColumns())
                .thenReturn(partitioned ? List.of(new Column("p", IntegerType.INT)) : List.of());
        SelectRelation select = Mockito.mock(SelectRelation.class);
        Mockito.when(select.hasLimit()).thenReturn(hasLimit);
        QueryStatement query = Mockito.mock(QueryStatement.class);
        Mockito.when(query.getQueryRelation()).thenReturn(select);
        InsertStmt insert = Mockito.mock(InsertStmt.class);
        Mockito.when(insert.getQueryStatement()).thenReturn(query);
        new IcebergSinkShuffleSpec(table).applyWriteDistributionMode(insert, sv);
    }

    private static void check(SessionVariable sv, String scope, ConnectorSinkShuffleMode mode) {
        Assertions.assertEquals(scope, sv.getConnectorSinkSortScope());
        Assertions.assertEquals(mode, sv.getConnectorSinkShuffleMode());
    }

    @Test
    public void testRange() {
        SessionVariable sv = enabled();
        apply(sv, RANGE, SORTED, true, false);
        check(sv, "host", ConnectorSinkShuffleMode.FORCE);

        // unknown partition count, e.g. the first load of a table
        partitions = 0;
        sv = enabled();
        apply(sv, RANGE, SORTED, true, false);
        check(sv, "host", ConnectorSinkShuffleMode.FORCE);

        sv = enabled();
        apply(sv, Map.of("write.distribution-mode", "RANGE"), SORTED, false, false);
        check(sv, "host", ConnectorSinkShuffleMode.AUTO);
    }

    @Test
    public void testNoShuffleOfOnePartitionOrOneWorker() {
        partitions = 1;
        SessionVariable sv = enabled();
        apply(sv, RANGE, SORTED, true, false);
        check(sv, "host", ConnectorSinkShuffleMode.AUTO);

        partitions = 2;
        workers = 1;
        sv = enabled();
        apply(sv, RANGE, SORTED, true, false);
        check(sv, "host", ConnectorSinkShuffleMode.AUTO);
    }

    @Test
    public void testUnchanged() {
        SessionVariable sv = enabled();
        // no property, other modes
        apply(sv, Map.of(), SORTED, true, false);
        apply(sv, Map.of("write.distribution-mode", "hash"), SORTED, true, false);
        apply(sv, Map.of("write.distribution-mode", "none"), SORTED, true, false);
        // no sort order, or one that the plan cannot sort by
        apply(sv, RANGE, SortOrder.unsorted(), true, false);
        apply(sv, RANGE, SortOrder.builderFor(SCHEMA)
                .asc(org.apache.iceberg.expressions.Expressions.bucket("k", 4)).asc("p").build(), true, false);
        // LIMIT leaves no sort in the plan
        apply(sv, RANGE, SORTED, true, true);
        check(sv, "file", ConnectorSinkShuffleMode.AUTO);

        // off by default
        sv = new SessionVariable();
        apply(sv, RANGE, SORTED, true, false);
        check(sv, "file", ConnectorSinkShuffleMode.AUTO);
    }

    @Test
    public void testSessionVariablesTakePrecedence() {
        SessionVariable sv = enabled();
        sv.setConnectorSinkSortScope("none");
        apply(sv, RANGE, SORTED, true, false);
        check(sv, "none", ConnectorSinkShuffleMode.AUTO);

        sv = enabled();
        sv.setConnectorSinkShuffleMode("never");
        apply(sv, RANGE, SORTED, true, false);
        check(sv, "host", ConnectorSinkShuffleMode.NEVER);
    }
}
