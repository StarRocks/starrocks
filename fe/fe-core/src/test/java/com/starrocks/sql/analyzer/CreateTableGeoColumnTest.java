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

package com.starrocks.sql.analyzer;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowExecutor;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.Type;
import com.starrocks.type.TypeDeserializer;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.PLANAR;
import static com.starrocks.type.GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOGRAPHY;
import static com.starrocks.type.GeoTypeDescriptor.LogicalType.GEOMETRY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CreateTableGeoColumnTest {
    private static final String DB = "geo_ddl";
    private static final String DUPLICATE = " DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1";
    private static final String REPLICATION = " PROPERTIES('replication_num'='1')";
    private static final String CREATE = "CREATE TABLE %s (id BIGINT NOT NULL, location GEOGRAPHY NULL,"
            + " shape GEOMETRY('EpSg:03857') NULL, custom_shape GEOMETRY('Local:City') NULL DEFAULT NULL)"
            + DUPLICATE + REPLICATION;
    private static ConnectContext context;
    private static StarRocksAssert sql;
    private boolean previousGate;
    private String previousMode;

    @BeforeAll
    static void createDatabase() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        context = UtFrameUtils.createDefaultCtx();
        sql = new StarRocksAssert(context).withDatabase(DB).useDatabase(DB);
    }

    @BeforeEach
    void openGate() {
        previousGate = Config.enable_experimental_geo_table;
        previousMode = Config.run_mode;
        Config.enable_experimental_geo_table = true;
    }

    @AfterEach
    void restoreGate() {
        Config.enable_experimental_geo_table = previousGate;
        setRunMode(previousMode);
    }

    @Test
    void createsNativeGeoColumnsWithCanonicalDescriptors() throws Exception {
        sql.withTable(CREATE.formatted("locations"));
        checkGeoColumns(table("locations"));

        List<String> types = List.of("bigint", "geography", "geometry('epsg:03857')", "geometry('local:city')");
        assertEquals(types, show("DESC locations").stream().map(row -> row.get(1)).toList());
        assertEquals(types, show("DESC locations ALL").stream().map(row -> row.get(3)).toList());

        String ddl = show("SHOW CREATE TABLE locations").get(0).get(1);
        assertTrue(ddl.contains("`location` GEOGRAPHY"), ddl);
        assertTrue(ddl.contains("`shape` GEOMETRY('EPSG:03857')"), ddl);
        assertTrue(ddl.contains("`custom_shape` GEOMETRY('LOCAL:CITY')"), ddl);

        assertTrue(ddl.startsWith("CREATE TABLE `locations`"), ddl);
        sql.withTable(ddl.replaceFirst("^CREATE TABLE `locations`", "CREATE TABLE `locations_copy`"));
        checkGeoColumns(table("locations_copy"));
    }

    @Test
    void preservesDistinctGeometryCrsIdentifiers() throws Exception {
        sql.withTable("CREATE TABLE crs_identity (id BIGINT NOT NULL,"
                + " shape GEOMETRY('EpSg:03857'), without_zero GEOMETRY('EPSG:3857'),"
                + " epsg4326 GEOMETRY('EPSG:4326'), crs84 GEOMETRY('OGC:CRS84'))" + DUPLICATE + REPLICATION);
        Table table = table("crs_identity");
        assertNotEquals(table.getColumn("shape").getType(), table.getColumn("without_zero").getType());
        assertNotEquals(table.getColumn("epsg4326").getType(), table.getColumn("crs84").getType());
    }

    private static void checkGeoColumns(Table table) {
        checkColumn(table.getColumn("location"), new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326));
        checkColumn(table.getColumn("shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857));
        checkColumn(table.getColumn("custom_shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null));
    }

    private static void checkColumn(Column column, GeoTypeDescriptor descriptor) {
        GeoType type = assertInstanceOf(GeoType.class, column.getType());
        assertFalse(type.isSupported());
        assertFalse(column.isKey());
        assertTrue(column.isAllowNull());
        assertNull(column.getDefaultValue());
        assertEquals(descriptor, type.getGeoDescriptor());
        assertEquals(descriptor, assertInstanceOf(GeoType.class,
                TypeDeserializer.fromThrift(column.toThrift().getType_desc())).getGeoDescriptor());
        assertEquals(descriptor, assertInstanceOf(GeoType.class,
                Column.fromProto(column.toProto()).getType()).getGeoDescriptor());
    }

    @ParameterizedTest
    @ValueSource(strings = {"shared_nothing", "shared_data"})
    void rejectsWhenGateIsClosed(String mode) {
        setRunMode(mode);
        Config.enable_experimental_geo_table = false;
        for (String type : List.of("GEOGRAPHY", "GEOMETRY('EPSG:03857')")) {
            rejectCreate(AnalysisException.class, "CREATE TABLE rejected (id BIGINT NOT NULL, g " + type + ")"
                    + DUPLICATE + REPLICATION, "Unsupported data type: " + type);
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "(id BIGINT NOT NULL, g GEOGRAPHY) PRIMARY KEY(id) DISTRIBUTED BY HASH(id) | require a DUPLICATE KEY",
            "(id BIGINT NOT NULL, g GEOGRAPHY) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) | require a DUPLICATE KEY",
            "(id BIGINT NOT NULL, g GEOGRAPHY REPLACE) AGGREGATE KEY(id) DISTRIBUTED BY HASH(id) | require a DUPLICATE KEY",
            "(id BIGINT NOT NULL, g GEOGRAPHY REPLACE_IF_NOT_NULL) AGGREGATE KEY(id) "
                    + "DISTRIBUTED BY HASH(id) | require a DUPLICATE KEY",
            "(g GEOGRAPHY NOT NULL, id BIGINT) DUPLICATE KEY(g) DISTRIBUTED BY HASH(id) | Invalid data type of key column 'g'",
            "(id BIGINT, g GEOGRAPHY) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) ORDER BY(g) | Sort key column[g]",
            "(id BIGINT, g GEOGRAPHY) DUPLICATE KEY(id) PARTITION BY (g) DISTRIBUTED BY HASH(id) | Invalid partition column 'g'",
            "(id BIGINT, g GEOGRAPHY, INDEX idx(g) USING BITMAP) DUPLICATE KEY(id) | is not supported in bitmap index",
            "(id BIGINT, g GEOGRAPHY NOT NULL) DUPLICATE KEY(id) | Native GEO value columns must be nullable",
            "(id BIGINT, g GEOGRAPHY DEFAULT 'x') DUPLICATE KEY(id) | only support DEFAULT NULL",
            "(id BIGINT, g GEOGRAPHY AS ST_GeogFromText('POINT (1 2)')) DUPLICATE KEY(id) | Generated columns cannot",
            "(id BIGINT, g ARRAY<GEOGRAPHY>) DUPLICATE KEY(id) | Nested GEO columns",
            "(id BIGINT, g MAP<INT, GEOGRAPHY>) DUPLICATE KEY(id) | Nested GEO columns",
            "(id BIGINT, g MAP<GEOGRAPHY, INT>) DUPLICATE KEY(id) | for map's key",
            "(id BIGINT, g STRUCT<f GEOGRAPHY>) DUPLICATE KEY(id) | Nested GEO columns"
    })
    void rejectsUnsupportedDefinitions(String definition, String message) {
        for (String mode : List.of("shared_nothing", "shared_data")) {
            setRunMode(mode);
            rejectCreate(AnalysisException.class, "CREATE TABLE rejected " + definition + REPLICATION, message);
        }
    }

    @Test
    void checksNestingDepthBeforeInspectingGeoLeaves() {
        int depth = Type.MAX_NESTING_DEPTH;
        String type = "ARRAY<".repeat(depth) + "GEOGRAPHY" + ">".repeat(depth);
        rejectCreate(AnalysisException.class, "CREATE TABLE rejected (id BIGINT, g " + type + ")" + DUPLICATE + REPLICATION,
                "Type exceeds the maximum nesting depth");
    }

    @Test
    void rejectsUnsupportedStorageRoles() {
        String prefix = "CREATE TABLE rejected (id BIGINT, g GEOGRAPHY) DUPLICATE KEY(id)";
        rejectCreate(DdlException.class, prefix + " DISTRIBUTED BY HASH(g) BUCKETS 1" + REPLICATION,
                "column can not be distribution column");
        rejectCreate(DdlException.class, prefix + " PARTITION BY RANGE(g) (PARTITION p VALUES LESS THAN (MAXVALUE))"
                + " DISTRIBUTED BY HASH(id) BUCKETS 1" + REPLICATION, "cannot be a range partition key");
        rejectCreate(DdlException.class, prefix + " DISTRIBUTED BY HASH(id) BUCKETS 1"
                + " PROPERTIES('replication_num'='1','bloom_filter_columns'='g')", "Invalid bloom filter column 'g'");
    }

    @ParameterizedTest
    @ValueSource(strings = {"shared_nothing", "shared_data"})
    void rejectsTemporaryNativeGeoTables(String mode) {
        setRunMode(mode);
        rejectAnalysis(CREATE.formatted("temporary_geo").replaceFirst("^CREATE TABLE", "CREATE TEMPORARY TABLE"),
                "Native GEO columns require a permanent internal OLAP table");
    }

    @Test
    void analyzesNativeGeoColumnsInSharedData() throws Exception {
        setRunMode("shared_data");
        CreateTableStmt statement = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(
                CREATE.formatted("lake_locations"), context);
        List<Column> columns = statement.getColumns();
        assertEquals(List.of("id", "location", "shape", "custom_shape"),
                columns.stream().map(Column::getName).toList());
        checkColumn(columns.get(1), new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326));
        checkColumn(columns.get(2), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857));
        checkColumn(columns.get(3), new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null));
    }

    private static void setRunMode(String mode) {
        Config.run_mode = mode;
        RunMode.detectRunMode();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"rollup_geog | GEOGRAPHY", "rollup_geom | GEOMETRY('EPSG:03857')"})
    void rejectsNativeGeoRollupColumns(String source, String type) throws Exception {
        String schema = " (id BIGINT NOT NULL, g " + type + " NULL)" + DUPLICATE;
        String message = "Native GEO columns are not supported in rollups";
        rejectCreate(DdlException.class, "CREATE TABLE rejected" + schema + " ROLLUP (geo_rollup (id,g))" + REPLICATION,
                message);

        sql.withTable("CREATE TABLE " + source + schema + REPLICATION);
        RuntimeException failure = assertThrows(RuntimeException.class,
                () -> sql.alterTable("ALTER TABLE " + source + " ADD ROLLUP geo_rollup (id,g)"));
        DdlException exception = assertInstanceOf(DdlException.class, failure.getCause());
        assertTrue(exception.getMessage().contains(message), exception::getMessage);
        assertFalse(((OlapTable) table(source)).hasMaterializedIndex("geo_rollup"));
    }

    @Test
    void allowsRollupWithoutGeoColumns() throws Exception {
        sql.withTable("CREATE TABLE plain_rollup_source (id BIGINT NOT NULL, v INT NULL, g GEOGRAPHY NULL)"
                + DUPLICATE + " ROLLUP (plain_rollup (id,v))" + REPLICATION);
        assertTrue(((OlapTable) table("plain_rollup_source")).hasMaterializedIndex("plain_rollup"));
    }

    @Test
    void ordinaryCreateTableRejectsInferredGeoColumn() throws Exception {
        CreateTableStmt stmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParserNotIncludeAnalyzer(
                "CREATE TABLE rejected (id BIGINT NOT NULL)" + DUPLICATE + REPLICATION, context);
        ColumnDef inferred = new ColumnDef("shape", new TypeDef(GeoType.createGeometryType("EPSG:3857")),
                false, null, null, true, ColumnDef.DefaultValueDef.NOT_SET, "");
        assertFalse(inferred.isExplicitSqlType());
        stmt.addColumnDef(inferred);

        SemanticException error = assertThrows(SemanticException.class, () -> Analyzer.analyze(stmt, context));
        assertEquals("Unsupported data type: GEOMETRY('EPSG:3857')", error.getDetailMsg());
        assertNull(table("rejected"));
    }

    @Test
    void createTableLikeStillRejectsNativeGeo() throws Exception {
        sql.withTable(CREATE.formatted("geo_source"));
        rejectAnalysis("CREATE TABLE rejected LIKE geo_source", "CREATE TABLE LIKE does not support native GEO columns");
        assertNull(table("rejected"));
    }

    @Test
    void addsNativeGeoValueColumnsAndPreservesTheirDescriptors() throws Exception {
        sql.withTable("CREATE TABLE geo_alter (id BIGINT NOT NULL, v INT)" + DUPLICATE + REPLICATION);
        alter("ALTER TABLE geo_alter ADD COLUMN g GEOGRAPHY NULL AFTER id");
        alter("ALTER TABLE geo_alter ADD COLUMN (shape GEOMETRY('epsg:3857') DEFAULT NULL,"
                + " local_shape GEOMETRY('Local:City'))");

        OlapTable altered = (OlapTable) table("geo_alter");
        assertEquals(List.of("id", "g", "v", "shape", "local_shape"),
                altered.getBaseSchema().stream().map(Column::getName).toList());
        checkColumn(altered.getBaseColumn("g"), new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326));
        checkColumn(altered.getBaseColumn("shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:3857", 3857));
        checkColumn(altered.getBaseColumn("local_shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null));

        Column shape = altered.getBaseColumn("shape");
        int uid = shape.getUniqueId();
        var columnId = shape.getColumnId();
        alter("ALTER TABLE geo_alter MODIFY COLUMN shape GEOMETRY('ePsG:3857') COMMENT 'same type'");
        shape = altered.getBaseColumn("shape");
        assertEquals("same type", shape.getComment());
        assertEquals(uid, shape.getUniqueId());
        assertEquals(columnId, shape.getColumnId());
        UtFrameUtils.parseStmtWithNewParser(
                "ALTER TABLE geo_alter MODIFY COLUMN local_shape GEOMETRY('LOCAL:CITY') AFTER g", context);

        alter("ALTER TABLE geo_alter DROP COLUMN shape");
        alter("ALTER TABLE geo_alter ADD COLUMN shape GEOMETRY('EPSG:03857')");
        assertTrue(altered.getBaseColumn("shape").getUniqueId() > uid);
        checkColumn(altered.getBaseColumn("shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857));
    }

    @Test
    void rejectsNativeGeoAlterOutsideItsScope() throws Exception {
        sql.withTable(CREATE.formatted("geo_reject"));
        sql.withTable("CREATE TABLE pk_alter (id BIGINT NOT NULL, v INT) PRIMARY KEY(id)"
                + " DISTRIBUTED BY HASH(id) BUCKETS 1" + REPLICATION);
        rejectAnalysis("ALTER TABLE pk_alter ADD COLUMN g GEOGRAPHY", "require a DUPLICATE KEY table");
        rejectAnalysis("ALTER TABLE geo_reject ADD COLUMN g GEOGRAPHY NULL TO missing_rollup",
                "not supported in rollups");
        rejectAnalysis("ALTER TABLE geo_reject ADD COLUMN g GEOGRAPHY NOT NULL", "must be nullable");
        rejectAnalysis("ALTER TABLE geo_reject ADD COLUMN g GEOGRAPHY DEFAULT 'x'", "only support DEFAULT NULL");
        rejectAnalysis("ALTER TABLE geo_reject ADD COLUMN g ARRAY<GEOGRAPHY>", "Unsupported data type");
        rejectAnalysis("ALTER TABLE geo_reject ADD COLUMN g GEOGRAPHY AS ST_GeogFromText('POINT (1 2)')",
                "Generated columns cannot");
        rejectAnalysis("ALTER TABLE geo_reject ADD COLUMN g GEOGRAPHY KEY", "Invalid data type of key column");

        for (String modification : List.of(
                "id GEOGRAPHY NULL",
                "location GEOMETRY('OGC:CRS84')",
                "shape GEOGRAPHY",
                "shape GEOMETRY('EPSG:3857')",
                "shape VARBINARY",
                "shape VARCHAR(100)",
                "shape INT AS (id + 1)")) {
            rejectAnalysis("ALTER TABLE geo_reject MODIFY COLUMN " + modification, "Cannot change native GEO column");
        }
        rejectAnalysis("ALTER TABLE geo_reject MODIFY COLUMN shape GEOMETRY('EPSG:03857') NOT NULL", "must be nullable");
        rejectAnalysis("ALTER TABLE geo_reject MODIFY COLUMN shape GEOMETRY('EPSG:03857') DEFAULT 'x'",
                "only support DEFAULT NULL");

        Config.enable_experimental_geo_table = false;
        rejectAnalysis("ALTER TABLE geo_reject ADD COLUMN g GEOGRAPHY", "Unsupported data type: GEOGRAPHY");
        rejectAnalysis("ALTER TABLE geo_reject MODIFY COLUMN location GEOGRAPHY", "Unsupported data type: GEOGRAPHY");
        alter("ALTER TABLE geo_reject ADD COLUMN ordinary INT");
        assertNull(table("geo_reject").getColumn("g"));
        checkColumn(table("geo_reject").getColumn("shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857));
    }

    private static void alter(String ddl) throws Exception {
        AlterTableStmt statement = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(ddl, context);
        context.getGlobalStateMgr().getLocalMetastore().alterTable(context, statement);
    }

    private static void rejectCreate(Class<? extends Exception> error, String ddl, String message) {
        Exception exception = assertThrows(error, () -> sql.withTable(ddl));
        assertTrue(exception.getMessage().contains(message), exception::getMessage);
        assertNull(table("rejected"));
    }

    private static void rejectAnalysis(String ddl, String message) {
        AnalysisException exception = assertThrows(AnalysisException.class,
                () -> UtFrameUtils.parseStmtWithNewParser(ddl, context));
        assertTrue(exception.getMessage().contains(message), exception::getMessage);
    }

    private static Table table(String name) {
        return context.getGlobalStateMgr().getLocalMetastore().getTable(DB, name);
    }

    private static List<List<String>> show(String ddl) throws Exception {
        ShowStmt statement = (ShowStmt) UtFrameUtils.parseStmtWithNewParser(ddl, context);
        return ShowExecutor.execute(statement, context).getResultRows();
    }
}
