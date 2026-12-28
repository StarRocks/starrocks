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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/alter/MaterializedViewHandlerTest.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.alter;

import com.google.api.client.util.Sets;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedIndex;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.sql.ast.AddRollupClause;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.CreateSyncMVStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.MVColumnItem;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.type.IntegerType;
import com.starrocks.type.JsonType;
import com.starrocks.type.VarcharType;
import mockit.Expectations;
import mockit.Injectable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

public class MaterializedViewHandlerTest {
    @Test
    public void testDifferentBaseTable(@Injectable CreateSyncMVStmt createMaterializedViewStmt,
                                       @Injectable Database db,
                                       @Injectable OlapTable olapTable) {
        new Expectations() {
            {
                createMaterializedViewStmt.getBaseIndexName();
                result = "t1";
                olapTable.getName();
                result = "t2";
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "processCreateMaterializedView", createMaterializedViewStmt,
                    db, olapTable);
            Assertions.fail();
        } catch (Exception e) {
            System.out.print(e.getMessage());
        }
    }

    @Test
    public void testNotNormalTable(@Injectable CreateSyncMVStmt createMaterializedViewStmt,
                                   @Injectable Database db,
                                   @Injectable OlapTable olapTable) {
        final String baseIndexName = "t1";
        new Expectations() {
            {
                createMaterializedViewStmt.getBaseIndexName();
                result = baseIndexName;
                olapTable.getName();
                result = baseIndexName;
                olapTable.getState();
                result = OlapTable.OlapTableState.ROLLUP;
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "processCreateMaterializedView", createMaterializedViewStmt,
                    db, olapTable);
            Assertions.fail();
        } catch (Exception e) {
            System.out.print(e.getMessage());
        }
    }

    @Test
    public void testErrorBaseIndexName(@Injectable CreateSyncMVStmt createMaterializedViewStmt,
                                       @Injectable Database db,
                                       @Injectable OlapTable olapTable) {
        final String baseIndexName = "t1";
        new Expectations() {
            {
                createMaterializedViewStmt.getBaseIndexName();
                result = baseIndexName;
                olapTable.getName();
                result = baseIndexName;
                olapTable.getState();
                result = OlapTable.OlapTableState.NORMAL;
                olapTable.getIndexMetaIdByName(baseIndexName);
                result = null;
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "processCreateMaterializedView",
                    createMaterializedViewStmt, db, olapTable);
            Assertions.fail();
        } catch (Exception e) {
            System.out.print(e.getMessage());
        }
    }

    @Test
    public void testRollupReplica(@Injectable CreateSyncMVStmt createMaterializedViewStmt,
                                  @Injectable Database db,
                                  @Injectable OlapTable olapTable,
                                  @Injectable PhysicalPartition partition,
                                  @Injectable MaterializedIndex materializedIndex) {
        final String baseIndexName = "t1";
        final Long baseIndexMetaId = Long.valueOf(1);
        new Expectations() {
            {
                createMaterializedViewStmt.getBaseIndexName();
                result = baseIndexName;
                olapTable.getName();
                result = baseIndexName;
                olapTable.getState();
                result = OlapTable.OlapTableState.NORMAL;
                olapTable.getIndexMetaIdByName(baseIndexName);
                result = baseIndexMetaId;
                olapTable.getPhysicalPartitions();
                result = Lists.newArrayList(partition);

                partition.getLatestIndex(baseIndexMetaId);
                result = materializedIndex;

                materializedIndex.getState();
                result = MaterializedIndex.IndexState.SHADOW;
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "processCreateMaterializedView",
                    createMaterializedViewStmt, db, olapTable);
            Assertions.fail();
        } catch (Exception e) {
            System.out.print(e.getMessage());
        }
    }

    @Test
    public void testDuplicateMVName(@Injectable CreateSyncMVStmt createMaterializedViewStmt,
                                    @Injectable OlapTable olapTable, @Injectable Database db) {
        final String mvName = "mv1";
        new Expectations() {
            {
                olapTable.hasMaterializedIndex(mvName);
                result = true;
                createMaterializedViewStmt.getMVName();
                result = mvName;
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "checkAndPrepareMaterializedView",
                    createMaterializedViewStmt, db, olapTable);
            Assertions.fail();
        } catch (Exception e) {
            System.out.print(e.getMessage());
        }
    }

    @Test
    public void testInvalidAggregateType(@Injectable CreateSyncMVStmt createMaterializedViewStmt,
                                         @Injectable OlapTable olapTable, @Injectable Database db) {
        final String mvName = "mv1";
        final String mvColumName = "mv_sum_k1";
        Column baseColumn = new Column("k1", IntegerType.BIGINT, false, AggregateType.SUM, "", "");
        MVColumnItem mvColumnItem = new MVColumnItem(mvColumName, IntegerType.BIGINT,
                AggregateType.SUM, null, false, null, true, Set.of("k1"));
        mvColumnItem.setIsKey(true);
        mvColumnItem.setAggregationType(null, false);
        new Expectations() {
            {
                olapTable.hasMaterializedIndex(mvName);
                result = false;
                createMaterializedViewStmt.getMVName();
                result = mvName;
                createMaterializedViewStmt.getMVColumnItemList();
                result = Lists.newArrayList(mvColumnItem);
                createMaterializedViewStmt.getMVKeysType();
                result = KeysType.AGG_KEYS;
                olapTable.getKeysType();
                result = KeysType.AGG_KEYS;
                olapTable.getBaseColumn(mvColumName);
                result = null;
                olapTable.getColumn("k1");
                result = baseColumn;
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "checkAndPrepareMaterializedView",
                    createMaterializedViewStmt, db, olapTable);
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("must be same as the aggregate type"), e.getMessage());
        }
    }

    @Test
    public void testInvalidKeysType(@Injectable CreateSyncMVStmt createMaterializedViewStmt,
                                    @Injectable OlapTable olapTable, @Injectable Database db) {
        new Expectations() {
            {
                createMaterializedViewStmt.getMVKeysType();
                result = KeysType.DUP_KEYS;
                olapTable.getKeysType();
                result = KeysType.AGG_KEYS;
            }
        };

        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "checkAndPrepareMaterializedView",
                    createMaterializedViewStmt, db, olapTable);
            Assertions.fail();
        } catch (Exception e) {
            System.out.print(e.getMessage());
        }
    }

    @Test
    public void testDuplicateTable(@Injectable CreateSyncMVStmt createMaterializedViewStmt,
                                   @Injectable OlapTable olapTable, @Injectable Database db) {
        final String mvName = "mv1";
        final String columnName1 = "k1";
        Column baseColumn1 = new Column(columnName1, VarcharType.VARCHAR, false, AggregateType.NONE, "", "");
        MVColumnItem mvColumnItem = new MVColumnItem(columnName1, VarcharType.VARCHAR, AggregateType.NONE, null,
                false, new SlotRef(null, columnName1), true, Sets.newHashSet());

        mvColumnItem.setIsKey(true);
        mvColumnItem.setAggregationType(null, false);
        new Expectations() {
            {
                olapTable.hasMaterializedIndex(mvName);
                result = false;
                createMaterializedViewStmt.getMVName();
                result = mvName;
                createMaterializedViewStmt.getMVColumnItemList();
                result = Lists.newArrayList(mvColumnItem);
                olapTable.getBaseColumn(columnName1);
                result = baseColumn1;
                olapTable.getKeysType();
                result = KeysType.DUP_KEYS;
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            List<Column> mvColumns = Deencapsulation.invoke(materializedViewHandler,
                    "checkAndPrepareMaterializedView",
                    createMaterializedViewStmt, db, olapTable);
            Assertions.assertEquals(1, mvColumns.size());
            Column newMVColumn = mvColumns.get(0);
            Assertions.assertEquals(columnName1, newMVColumn.getName());
            Assertions.assertTrue(newMVColumn.isKey());
            Assertions.assertEquals(null, newMVColumn.getAggregationType());
            Assertions.assertEquals(false, newMVColumn.isAggregationTypeImplicit());
            Assertions.assertTrue(newMVColumn.getType().isVarchar());
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    public void testRollupRejectsJsonKeyColumn(@Injectable OlapTable olapTable, @Injectable Database db) {
        // Explicit DUPLICATE KEY listing a JSON column must be rejected, mirroring
        // base-table key validation. Otherwise the JSON column becomes a rollup sort
        // key and the BE crashes while building the sort-key tuple.
        final long baseIndexMetaId = 1L;
        final String rollupName = "r_json_key";
        Column idColumn = new Column("id", IntegerType.BIGINT, true, AggregateType.NONE, "", "");
        Column jsonColumn = new Column("j", JsonType.JSON, false, AggregateType.NONE, "", "");
        AddRollupClause addRollupClause = new AddRollupClause(rollupName,
                Lists.newArrayList("id", "j"), Lists.newArrayList("id", "j"), null, null);
        new Expectations() {
            {
                olapTable.hasMaterializedIndex(rollupName);
                result = false;
                olapTable.getKeysType();
                result = KeysType.DUP_KEYS;
                olapTable.getSchemaByIndexMetaId(baseIndexMetaId);
                result = Lists.newArrayList(idColumn, jsonColumn);
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "checkAndPrepareMaterializedView",
                    addRollupClause, olapTable, baseIndexMetaId);
            Assertions.fail("expected DdlException for JSON key column");
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("Invalid data type of key column 'j'"),
                    e.getMessage());
        }
    }

    @Test
    public void testRollupDemotesJsonToValueColumn(@Injectable OlapTable olapTable, @Injectable Database db) {
        // Auto key derivation (no explicit DUPLICATE KEY) must stop promoting keys at a
        // non-sortable type, so the JSON column is added as a value column rather than a key.
        final long baseIndexMetaId = 1L;
        final String rollupName = "r_json_value";
        Column idColumn = new Column("id", IntegerType.BIGINT, true, AggregateType.NONE, "", "");
        Column jsonColumn = new Column("j", JsonType.JSON, false, AggregateType.NONE, "", "");
        AddRollupClause addRollupClause = new AddRollupClause(rollupName,
                Lists.newArrayList("id", "j"), null, null, null);
        new Expectations() {
            {
                olapTable.hasMaterializedIndex(rollupName);
                result = false;
                olapTable.getKeysType();
                result = KeysType.DUP_KEYS;
                olapTable.getSchemaByIndexMetaId(baseIndexMetaId);
                result = Lists.newArrayList(idColumn, jsonColumn);
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            List<Column> rollupSchema = Deencapsulation.invoke(materializedViewHandler,
                    "checkAndPrepareMaterializedView", addRollupClause, olapTable, baseIndexMetaId);
            Assertions.assertEquals(2, rollupSchema.size());
            Column idResult = rollupSchema.stream().filter(c -> c.getName().equals("id")).findFirst().orElseThrow();
            Column jsonResult = rollupSchema.stream().filter(c -> c.getName().equals("j")).findFirst().orElseThrow();
            Assertions.assertTrue(idResult.isKey());
            Assertions.assertFalse(jsonResult.isKey(), "JSON column must not be a rollup key");
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }
    }

    @Test
    public void checkInvalidPartitionKeyMV(@Injectable CreateSyncMVStmt createMaterializedViewStmt,
                                           @Injectable OlapTable olapTable, @Injectable Database db) {
        final String mvName = "mv1";
        final String columnName1 = "k1";
        final String mvColumnName = "mv_sum_k1";
        MVColumnItem mvColumnItem = new MVColumnItem(mvColumnName, IntegerType.BIGINT, null, null,
                false, new SlotRef(null, columnName1), true, Set.of(columnName1));
        mvColumnItem.setIsKey(false);
        mvColumnItem.setAggregationType(AggregateType.SUM, false);
        List<String> partitionColumnNames = Lists.newArrayList();
        partitionColumnNames.add(columnName1);
        new Expectations() {
            {
                olapTable.hasMaterializedIndex(mvName);
                result = false;
                createMaterializedViewStmt.getMVName();
                result = mvName;
                createMaterializedViewStmt.getMVColumnItemList();
                result = Lists.newArrayList(mvColumnItem);
                olapTable.getKeysType();
                result = KeysType.DUP_KEYS;
                olapTable.getPartitionColumnNames();
                result = partitionColumnNames;
                olapTable.getBaseColumn(mvColumnName);
                result = null;
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "checkAndPrepareMaterializedView",
                    createMaterializedViewStmt, db, olapTable);
            Assertions.fail();
        } catch (Exception e) {
            Assertions.assertTrue(e.getMessage().contains("must be key column in mv"), e.getMessage());
        }
    }

    @Test
    public void testCheckDropMaterializedView(@Injectable OlapTable olapTable, @Injectable PhysicalPartition partition,
                                              @Injectable MaterializedIndex materializedIndex,
                                              @Injectable Database db) {
        String mvName = "mv_1";
        new Expectations() {
            {
                olapTable.getState();
                result = OlapTable.OlapTableState.NORMAL;
                olapTable.getName();
                result = "table1";
                olapTable.hasMaterializedIndex(mvName);
                result = true;
                olapTable.getIndexMetaIdByName(mvName);
                result = 1L;
                olapTable.getSchemaHashByIndexMetaId(1L);
                result = 1;

                olapTable.getPhysicalPartitions();
                result = Lists.newArrayList(partition);

                partition.getLatestIndex(1L);
                result = materializedIndex;
            }
        };
        MaterializedViewHandler materializedViewHandler = new MaterializedViewHandler();
        try {
            Deencapsulation.invoke(materializedViewHandler, "checkDropMaterializedView", mvName, olapTable);
        } catch (Exception e) {
            Assertions.fail(e.getMessage());
        }

    }

}
