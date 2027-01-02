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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.DeltaLakeTable;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class ExternalBaseSnapshotTest {

    private static final String DB = "db";
    private static final String UUID = "uuid";
    private static final long BASE_VERSION = 0L;
    private static final long BUMPED_VERSION = 1L;
    private static final List<Column> INT_ID = List.of(new Column("id", IntegerType.INT));

    @Test
    public void test_sameVersion_matches() {
        // Given a baseline taken at a version
        // CASE WHEN the table is still at that version THEN the baseline matches

        ExternalBaseSnapshot baseline = baselineOf("same_version", INT_ID);

        boolean actual = baseline.matches(table("same_version", BASE_VERSION, INT_ID));

        Assertions.assertTrue(actual);
    }

    @Test
    public void test_bumpedVersionSameSchema_matches() {
        // Given a baseline taken before a data-only commit
        // CASE WHEN the version bumps but the columns are identical THEN the baseline still matches

        ExternalBaseSnapshot baseline = baselineOf("data_only", INT_ID);

        boolean actual = baseline.matches(table("data_only", BUMPED_VERSION, INT_ID));

        Assertions.assertTrue(actual);
    }

    @Test
    public void test_columnTypeChange() {
        // Given a baseline taken while column id was INT
        // CASE WHEN the next version makes id BIGINT THEN the baseline no longer matches

        ExternalBaseSnapshot baseline = baselineOf("type_change", INT_ID);

        boolean actual = baseline.matches(table("type_change", BUMPED_VERSION,
                List.of(new Column("id", IntegerType.BIGINT))));

        Assertions.assertFalse(actual);
    }

    @Test
    public void test_columnTypeLengthChange() {
        // Given a baseline taken while column name was VARCHAR(50)
        // CASE WHEN the next version widens it to VARCHAR(100) THEN the baseline no longer matches

        ExternalBaseSnapshot baseline = baselineOf("length_change",
                List.of(new Column("name", TypeFactory.createVarcharType(50))));

        boolean actual = baseline.matches(table("length_change", BUMPED_VERSION,
                List.of(new Column("name", TypeFactory.createVarcharType(100)))));

        Assertions.assertFalse(actual);
    }

    @Test
    public void test_columnNameChange() {
        // Given a baseline with one INT column named id
        // CASE WHEN the next version renames it to key THEN the baseline no longer matches

        ExternalBaseSnapshot baseline = baselineOf("name_change", INT_ID);

        boolean actual = baseline.matches(table("name_change", BUMPED_VERSION,
                List.of(new Column("key", IntegerType.INT))));

        Assertions.assertFalse(actual);
    }

    @Test
    public void test_addedColumn() {
        // Given a baseline with one column
        // CASE WHEN the next version appends a column THEN the baseline no longer matches

        ExternalBaseSnapshot baseline = baselineOf("added_column", INT_ID);

        boolean actual = baseline.matches(table("added_column", BUMPED_VERSION,
                List.of(new Column("id", IntegerType.INT), new Column("name", IntegerType.INT))));

        Assertions.assertFalse(actual);
    }

    @Test
    public void test_hiddenMetaColumn_ignored() {
        // Given a baseline taken over the visible columns only
        // CASE WHEN the next version also carries a hidden meta column THEN the baseline still matches,
        // since StarRocks synthesizes that column rather than reading it from the Delta log

        ExternalBaseSnapshot baseline = baselineOf("hidden_column", INT_ID);
        Column hiddenFilePath = new Column(DeltaLakeTable.FILE_PATH, StringType.STRING, true);
        hiddenFilePath.setIsHidden(true);

        boolean actual = baseline.matches(table("hidden_column", BUMPED_VERSION,
                List.of(new Column("id", IntegerType.INT), hiddenFilePath)));

        Assertions.assertTrue(actual);
    }

    @Test
    public void test_tableWithoutSnapshot_unsupported() {
        // Given a Delta table whose snapshot has been cleared
        // CASE WHEN a baseline is taken of it THEN there is none, since its version cannot be read

        DeltaLakeTable table = table("no_snapshot", BASE_VERSION, INT_ID);
        table.clearMetadata();

        boolean actual = ExternalBaseSnapshot.of(table).isPresent();

        Assertions.assertFalse(actual);
    }

    private ExternalBaseSnapshot baselineOf(String tableName, List<Column> schema) {
        return ExternalBaseSnapshot.of(table(tableName, BASE_VERSION, schema)).orElseThrow();
    }

    private DeltaLakeTable table(String tableName, long version, List<Column> schema) {
        return DeltaTestTables.deltaTable(DB, tableName, UUID, version, schema);
    }
}
