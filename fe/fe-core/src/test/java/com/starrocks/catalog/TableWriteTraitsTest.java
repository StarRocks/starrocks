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

package com.starrocks.catalog;

import com.starrocks.catalog.system.SystemTable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.parser.SqlParser;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.Set;

import static com.starrocks.catalog.TableWriteTrait.CHECKED_ASSIGNMENT;
import static com.starrocks.catalog.TableWriteTrait.CONNECTOR_SINK_OVERWRITE;
import static com.starrocks.catalog.TableWriteTrait.DATA_FILE_SINK;
import static com.starrocks.catalog.TableWriteTrait.EXTERNAL_WRITE_TARGET;
import static com.starrocks.catalog.TableWriteTrait.HIVE_STYLE_STATIC_PARTITION;
import static com.starrocks.catalog.TableWriteTrait.INTERNAL_CATALOG_UNSUPPORTED;
import static com.starrocks.catalog.TableWriteTrait.NO_LOAD_TRANSACTION;
import static com.starrocks.catalog.TableWriteTrait.PIPELINE_SINK;
import static com.starrocks.catalog.TableWriteTrait.TABLE_SINK_FRAGMENT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins which table types each INSERT-path decision applies to. The expected sets are the table-type lists
 * the planner, analyzer and executor used before the traits existed (hard-coded isIcebergTable() ||
 * isHiveTable() || ... checks), so a change to any set here is a behavior change of INSERT.
 */
public class TableWriteTraitsTest {

    private static Set<TableWriteTrait> traitsOf(Class<? extends Table> clazz) {
        // Each table class declares its traits, so no table state is needed.
        return Mockito.mock(clazz, Mockito.CALLS_REAL_METHODS).getWriteTraits();
    }

    private static void assertTraits(Class<? extends Table> clazz, TableWriteTrait... expected) {
        assertEquals(setOf(expected), traitsOf(clazz), clazz.getSimpleName());
    }

    private static Set<TableWriteTrait> setOf(TableWriteTrait... traits) {
        return traits.length == 0 ? EnumSet.noneOf(TableWriteTrait.class)
                : EnumSet.copyOf(Arrays.asList(traits));
    }

    @Test
    public void testOlapTable() {
        assertEquals(setOf(PIPELINE_SINK, TABLE_SINK_FRAGMENT), traitsOf(OlapTable.class));
    }

    @Test
    public void testExternalOlapTableInheritsOlapTraits() {
        // ExternalOlapTable has a remote transaction, so it is not NO_LOAD_TRANSACTION.
        assertEquals(setOf(PIPELINE_SINK, TABLE_SINK_FRAGMENT), traitsOf(ExternalOlapTable.class));
    }

    @Test
    public void testMaterializedViewInheritsOlapTraits() {
        assertEquals(setOf(PIPELINE_SINK, TABLE_SINK_FRAGMENT), traitsOf(MaterializedView.class));
    }

    @Test
    public void testMysqlTable() {
        assertTraits(MysqlTable.class, PIPELINE_SINK);
    }

    @Test
    public void testIcebergTable() {
        assertTraits(IcebergTable.class, DATA_FILE_SINK, PIPELINE_SINK, TABLE_SINK_FRAGMENT,
                HIVE_STYLE_STATIC_PARTITION, EXTERNAL_WRITE_TARGET, CONNECTOR_SINK_OVERWRITE,
                INTERNAL_CATALOG_UNSUPPORTED, NO_LOAD_TRANSACTION, CHECKED_ASSIGNMENT);
    }

    @Test
    public void testHiveTable() {
        assertTraits(HiveTable.class, DATA_FILE_SINK, PIPELINE_SINK, TABLE_SINK_FRAGMENT,
                HIVE_STYLE_STATIC_PARTITION, EXTERNAL_WRITE_TARGET, CONNECTOR_SINK_OVERWRITE,
                INTERNAL_CATALOG_UNSUPPORTED, NO_LOAD_TRANSACTION, CHECKED_ASSIGNMENT);
    }

    @Test
    public void testPaimonTable() {
        // Paimon has its own static partition path and no file sink, so it lacks DATA_FILE_SINK,
        // HIVE_STYLE_STATIC_PARTITION and INTERNAL_CATALOG_UNSUPPORTED.
        assertTraits(PaimonTable.class, PIPELINE_SINK, TABLE_SINK_FRAGMENT, EXTERNAL_WRITE_TARGET,
                CONNECTOR_SINK_OVERWRITE, NO_LOAD_TRANSACTION);
    }

    @Test
    public void testDeltaLakeTable() {
        // Appends only: no static partition INSERT and no connector-side INSERT OVERWRITE. A Delta commit is not a
        // StarRocks load transaction.
        assertTraits(DeltaLakeTable.class, DATA_FILE_SINK, PIPELINE_SINK, TABLE_SINK_FRAGMENT,
                EXTERNAL_WRITE_TARGET, NO_LOAD_TRANSACTION);
        assertEquals(DeltaLakeTable.WRITE_TRAITS, traitsOf(LightWeightDeltaLakeTable.class));
    }

    @Test
    public void testTableFunctionTable() {
        assertTraits(TableFunctionTable.class, DATA_FILE_SINK, PIPELINE_SINK, TABLE_SINK_FRAGMENT,
                NO_LOAD_TRANSACTION);
    }

    @Test
    public void testBlackHoleTable() {
        // No TABLE_SINK_FRAGMENT: a black hole sink never got a sink DOP or a per-type fragment flag.
        assertTraits(BlackHoleTable.class, PIPELINE_SINK, NO_LOAD_TRANSACTION);
    }

    @Test
    public void testSystemTable() {
        assertTraits(SystemTable.class, NO_LOAD_TRANSACTION);
    }

    @Test
    public void testSubclassesInheritTraits() {
        assertEquals(IcebergTable.WRITE_TRAITS, traitsOf(LightWeightIcebergTable.class));
    }

    @Test
    public void testSpecifyKeyPartitionFollowsTrait() {
        InsertStmt stmt = (InsertStmt) SqlParser.parseSingleStatement(
                "INSERT INTO t PARTITION (p = '1') SELECT 1", SqlModeHelper.MODE_DEFAULT);
        assertTrue(stmt.isStaticKeyPartitionInsert());

        stmt.setTargetTable(new HiveTable());
        assertTrue(stmt.isSpecifyKeyPartition());
        // Any table class that declares the trait gets the static partition handling, whatever its type.
        stmt.setTargetTable(new Table(Table.TableType.DELTALAKE) {
            @Override
            public Set<TableWriteTrait> getWriteTraits() {
                return setOf(HIVE_STYLE_STATIC_PARTITION);
            }
        });
        assertTrue(stmt.isSpecifyKeyPartition());
        stmt.setTargetTable(new PaimonTable());
        assertFalse(stmt.isSpecifyKeyPartition());
    }

    @Test
    public void testOtherTablesHaveNoTraits() {
        // A table class that does not override getWriteTraits() is not treated specially by INSERT, whatever its type.
        for (Table.TableType type : Table.TableType.values()) {
            assertEquals(setOf(), new Table(type).getWriteTraits(), type.name());
        }
        assertEquals(setOf(), traitsOf(View.class));
    }
}
