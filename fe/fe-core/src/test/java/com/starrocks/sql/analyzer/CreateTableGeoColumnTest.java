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

import com.starrocks.alter.AlterJobException;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ShowExecutor;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.AlterTableStmt;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.CreateTemporaryTableAsSelectStmt;
import com.starrocks.sql.ast.CreateTemporaryTableStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.ShowStmt;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.Type;
import com.starrocks.type.TypeDeserializer;
import com.starrocks.type.TypeFactory;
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
    private static final String HASH = " DISTRIBUTED BY HASH(id) BUCKETS 1";
    private static final String DUPLICATE = " DUPLICATE KEY(id)" + HASH;
    private static final String AGGREGATE = " AGGREGATE KEY(id)";
    private static final String UNIQUE = " UNIQUE KEY(id)" + HASH;
    private static final String REPLICATION = " PROPERTIES('replication_num'='1')";
    private static final String CREATE = "CREATE TABLE %s (id BIGINT NOT NULL, location GEOGRAPHY NOT NULL,"
            + " shape GEOMETRY('EpSg:03857') NOT NULL, custom_shape GEOMETRY('Local:City') NOT NULL,"
            + " optional_location GEOGRAPHY, optional_shape GEOMETRY('EPSG:3857') NULL DEFAULT NULL)"
            + DUPLICATE + REPLICATION;
    private static final String CREATE_TEMPORARY = CREATE.replaceFirst("^CREATE TABLE", "CREATE TEMPORARY TABLE");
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
        checkGeoColumns(table("locations").getBaseSchema());

        List<String> types = List.of("bigint", "geography", "geometry('epsg:03857')", "geometry('local:city')",
                "geography", "geometry('epsg:3857')");
        List<String> nullables = List.of("NO", "NO", "NO", "NO", "YES", "YES");
        List<List<String>> desc = show("DESC locations");
        List<List<String>> descAll = show("DESC locations ALL");
        assertEquals(types, desc.stream().map(row -> row.get(1)).toList());
        assertEquals(types, descAll.stream().map(row -> row.get(3)).toList());
        assertEquals(nullables, desc.stream().map(row -> row.get(2)).toList());
        assertEquals(nullables, descAll.stream().map(row -> row.get(4)).toList());

        String ddl = show("SHOW CREATE TABLE locations").get(0).get(1);
        assertTrue(ddl.contains("`location` GEOGRAPHY NOT NULL"), ddl);
        assertTrue(ddl.contains("`shape` GEOMETRY('EPSG:03857') NOT NULL"), ddl);
        assertTrue(ddl.contains("`custom_shape` GEOMETRY('LOCAL:CITY') NOT NULL"), ddl);

        assertTrue(ddl.startsWith("CREATE TABLE `locations`"), ddl);
        sql.withTable(ddl.replaceFirst("^CREATE TABLE `locations`", "CREATE TABLE `locations_copy`"));
        checkGeoColumns(table("locations_copy").getBaseSchema());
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

    @Test
    void createsNativeGeoUniqueValueColumns() throws Exception {
        sql.withTable("CREATE TABLE unique_geo (id BIGINT NOT NULL, version INT, g GEOGRAPHY DEFAULT NULL,"
                + " m GEOMETRY('EPSG:03857') REPLACE NOT NULL)" + UNIQUE + REPLICATION);
        String ddl = show("SHOW CREATE TABLE unique_geo").get(0).get(1);
        assertTrue(ddl.contains("UNIQUE KEY(`id`)"), ddl);
        assertFalse(ddl.contains(" REPLACE"), ddl);
        sql.withTable(ddl.replaceFirst("^CREATE TABLE `unique_geo`", "CREATE TABLE `unique_geo_copy`"));
        for (String name : List.of("unique_geo", "unique_geo_copy")) {
            OlapTable created = assertInstanceOf(OlapTable.class, table(name));
            assertEquals(KeysType.UNIQUE_KEYS, created.getKeysType());
            checkColumn(created.getColumn("g"), new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326), true);
            checkColumn(created.getColumn("m"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857), false);
            for (String value : List.of("version", "g", "m")) {
                Column column = created.getColumn(value);
                assertEquals(AggregateType.REPLACE, column.getAggregationType());
                assertTrue(column.isAggregationTypeImplicit());
                assertEquals(AggregateType.REPLACE, Column.fromProto(column.toProto()).getAggregationType());
            }
        }

        for (String create : List.of("CREATE TABLE", "CREATE TEMPORARY TABLE")) {
            rejectAnalysis(create + " rejected" + UNIQUE + " AS SELECT id, g FROM unique_geo",
                    "CTAS does not support UNIQUE_KEYS table");
        }
        rejectAnalysis("CREATE TABLE rejected LIKE unique_geo", "CREATE TABLE LIKE does not support native GEO columns");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"unique_geo_add|ADD COLUMN extra GEOGRAPHY",
            "unique_geo_add_many|ADD COLUMN (extra INT, p GEOMETRY('EPSG:03857'))",
            "unique_geo_modify|MODIFY COLUMN m GEOMETRY('EPSG:03857') NOT NULL COMMENT 'same type'"})
    void analyzesNativeGeoUniqueAlter(String tableName, String clause) throws Exception {
        sql.withTable("CREATE TABLE " + tableName + " (id BIGINT NOT NULL, m GEOMETRY('EPSG:03857') NOT NULL)"
                + UNIQUE + REPLICATION);
        assertInstanceOf(AlterTableStmt.class,
                UtFrameUtils.parseStmtWithNewParser("ALTER TABLE " + tableName + " " + clause, context));
    }

    @Test
    void altersNativeGeoUniqueValueColumns() throws Exception {
        sql.withTable("CREATE TABLE unique_geo_alter (id BIGINT NOT NULL, v INT, m GEOMETRY('EPSG:03857') NOT NULL)"
                + UNIQUE + REPLICATION);
        OlapTable target = (OlapTable) table("unique_geo_alter");
        String alter = "ALTER TABLE unique_geo_alter ";
        Column original = target.getBaseColumn("m");
        alter(alter + "MODIFY COLUMN m GEOMETRY('epsg:03857') NOT NULL COMMENT 'same type'");
        Column modified = target.getBaseColumn("m");
        checkColumn(modified, new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857), false);
        assertEquals(original.getColumnId(), modified.getColumnId());
        assertEquals(original.getUniqueId(), modified.getUniqueId());
        assertEquals("same type", modified.getComment());
        alter(alter + "ADD COLUMN g GEOGRAPHY NULL AFTER id");
        alter(alter + "ADD COLUMN (p GEOMETRY('EPSG:03857') DEFAULT NULL, local_shape GEOMETRY('LOCAL:CITY'))");
        checkColumn(target.getBaseColumn("g"), new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326), true);
        checkColumn(target.getBaseColumn("p"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857), true);
        checkColumn(target.getBaseColumn("local_shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null), true);
        for (String value : List.of("v", "m", "g", "p", "local_shape")) {
            Column column = target.getBaseColumn(value);
            assertEquals(AggregateType.REPLACE, column.getAggregationType());
            assertTrue(column.isAggregationTypeImplicit());
        }
        alter(alter + "ADD COLUMN scratch GEOGRAPHY, DROP COLUMN scratch");
        assertNull(target.getBaseColumn("scratch"));
        alter(alter + "ADD COLUMN scalar INT");
        assertEquals(AggregateType.REPLACE, target.getBaseColumn("scalar").getAggregationType());
    }

    @Test
    void rejectsUnsupportedNativeGeoUniqueAlter() throws Exception {
        sql.withTable("CREATE TABLE unique_geo_reject (id BIGINT NOT NULL, v INT, g GEOGRAPHY,"
                + " p GEOMETRY('EPSG:03857'))" + UNIQUE + REPLICATION);
        String alter = "ALTER TABLE unique_geo_reject ";
        String before = show("SHOW CREATE TABLE unique_geo_reject").get(0).get(1);
        rejectAnalysis(alter + "ADD COLUMN (x INT, bad GEOGRAPHY NOT NULL)", "must be nullable");
        rejectAnalysis(alter + "ADD COLUMN bad GEOGRAPHY DEFAULT 'x'", "only support DEFAULT NULL");
        rejectAnalysis(alter + "ADD COLUMN bad GEOGRAPHY KEY", "Invalid data type of key column");
        rejectAlter(alter + "ADD COLUMN bad GEOGRAPHY REPLACE",
                "Can not assign aggregation method on column in Unique data model table: bad");
        rejectAlter(alter + "MODIFY COLUMN g GEOGRAPHY REPLACE_IF_NOT_NULL",
                "Can not assign aggregation method on column in Unique data model table: g");
        rejectAlter(alter + "MODIFY COLUMN g GEOGRAPHY NOT NULL", "Can not change from nullable to non-nullable");
        rejectAlter(alter + "MODIFY COLUMN g GEOMETRY('OGC:CRS84')", "Can not change GEOGRAPHY to GEOMETRY('OGC:CRS84')");
        rejectAlter(alter + "MODIFY COLUMN p GEOMETRY('EPSG:3857')",
                "Can not change GEOMETRY('EPSG:03857') to GEOMETRY('EPSG:3857')");
        rejectAlter(alter + "MODIFY COLUMN g INT", "Can not change GEOGRAPHY to INT");
        rejectAlter(alter + "MODIFY COLUMN v GEOGRAPHY", "Can not change INT to GEOGRAPHY");
        Config.enable_experimental_geo_table = false;
        rejectAnalysis(alter + "ADD COLUMN bad GEOGRAPHY", "Unsupported data type: GEOGRAPHY");
        rejectAnalysis(alter + "MODIFY COLUMN g GEOGRAPHY", "Unsupported data type: GEOGRAPHY");
        assertEquals(before, show("SHOW CREATE TABLE unique_geo_reject").get(0).get(1));
        assertTrue(show("SHOW ALTER TABLE COLUMN WHERE TableName = 'unique_geo_reject'").isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"shared_nothing", "shared_data"})
    void analyzesTemporaryNativeGeoUniqueTable(String mode) throws Exception {
        setRunMode(mode);
        String ddl = CREATE_TEMPORARY.formatted("temp_unique_geo").replace(DUPLICATE, UNIQUE);
        CreateTemporaryTableStmt statement = assertInstanceOf(CreateTemporaryTableStmt.class,
                UtFrameUtils.parseStmtWithNewParser(ddl, context));
        assertEquals(KeysType.UNIQUE_KEYS, statement.getKeysDesc().getKeysType());
        assertEquals(context.getSessionId(), statement.getSessionId());
        checkGeoColumns(statement.getColumns());
    }

    @ParameterizedTest
    @ValueSource(strings = {"GEOGRAPHY", "GEOMETRY('EPSG:03857')"})
    void nativeGeoAggregateNullabilityMatchesOrdinaryColumns(String type) throws Exception {
        boolean geography = type.equals("GEOGRAPHY");
        String name = geography ? "agg_nullability_geog" : "agg_nullability_geom";
        String ddl = ("CREATE TABLE %s (id BIGINT NOT NULL, required_geo %s REPLACE NOT NULL,"
                + " implicit_geo %s REPLACE, explicit_geo %s REPLACE NULL, default_geo %s REPLACE NULL DEFAULT NULL,"
                + " keep_implicit %s REPLACE_IF_NOT_NULL, keep_explicit %s REPLACE_IF_NOT_NULL NULL,"
                + " keep_default %s REPLACE_IF_NOT_NULL DEFAULT NULL, keep_required %s REPLACE_IF_NOT_NULL NOT NULL,"
                + " ordinary BIGINT REPLACE_IF_NOT_NULL NOT NULL)")
                .formatted(name, type, type, type, type, type, type, type, type)
                + (geography ? AGGREGATE : "") + HASH + REPLICATION;
        GeoTypeDescriptor descriptor = geography
                ? new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326)
                : new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857);

        CreateTableStmt stmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(ddl, context);
        assertEquals(!geography, stmt.getKeysDesc().isKeysColumnsDerived());
        assertFalse(stmt.getColumnDefs().get(1).isAllowNull());
        assertTrue(stmt.getColumnDefs().get(8).isAllowNull());
        assertEquals(stmt.getColumnDefs().get(9).isAllowNull(), stmt.getColumnDefs().get(8).isAllowNull());

        sql.withTable(ddl);
        String shown = show("SHOW CREATE TABLE " + name).get(0).get(1);
        assertTrue(shown.contains("REPLACE NOT NULL"), shown);
        String copy = name + "_copy";
        sql.withTable(shown.replaceFirst("^CREATE TABLE `" + name + "`", "CREATE TABLE `" + copy + "`"));
        for (String tab : List.of(name, copy)) {
            Table created = table(tab);
            checkColumn(created.getColumn("required_geo"), descriptor, false);
            for (String nullable : List.of("implicit_geo", "explicit_geo", "default_geo",
                    "keep_implicit", "keep_explicit", "keep_default", "keep_required")) {
                checkColumn(created.getColumn(nullable), descriptor, true);
            }
            assertEquals(created.getColumn("ordinary").isAllowNull(), created.getColumn("keep_required").isAllowNull());
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "agg_geog_replace | GEOGRAPHY | REPLACE | NULL | true",
            "agg_geog_rinn | GEOGRAPHY | REPLACE_IF_NOT_NULL | DEFAULT NULL | false",
            "agg_geom_replace | GEOMETRY('EPSG:03857') | REPLACE | NULL DEFAULT NULL | false",
            "agg_geom_rinn | GEOMETRY('LOCAL:CITY') | REPLACE_IF_NOT_NULL | '' | true"
    })
    void createsNativeGeoAggregateColumns(String name, String type, AggregateType aggregate, String modifier,
                                          boolean explicitKeys) throws Exception {
        String ddl = "CREATE TABLE %s (id BIGINT NOT NULL, g %s %s %s)".formatted(name, type, aggregate, modifier)
                + (explicitKeys ? AGGREGATE : "") + HASH + REPLICATION;
        GeoTypeDescriptor descriptor = switch (name) {
            case "agg_geom_replace" -> new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857);
            case "agg_geom_rinn" -> new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null);
            default -> new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326);
        };
        CreateTableStmt stmt = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(ddl, context);
        assertEquals(!explicitKeys, stmt.getKeysDesc().isKeysColumnsDerived());
        sql.withTable(ddl);
        OlapTable created = assertInstanceOf(OlapTable.class, table(name));
        assertEquals(KeysType.AGG_KEYS, created.getKeysType());
        Column column = created.getColumn("g");
        assertEquals(aggregate, column.getAggregationType());
        assertEquals(aggregate, Column.fromProto(column.toProto()).getAggregationType());
        checkColumn(column, descriptor, true);

        Column restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(column), Column.class);
        assertEquals(aggregate, restored.getAggregationType());
        assertEquals(column.getColumnId(), restored.getColumnId());
        assertEquals(column.getUniqueId(), restored.getUniqueId());
        checkColumn(restored, descriptor, true);

        String copy = name + "_copy";
        String shown = show("SHOW CREATE TABLE " + name).get(0).get(1);
        sql.withTable(shown.replaceFirst("^CREATE TABLE `" + name + "`", "CREATE TABLE `" + copy + "`"));
        OlapTable recreated = assertInstanceOf(OlapTable.class, table(copy));
        assertEquals(KeysType.AGG_KEYS, recreated.getKeysType());
        assertEquals(aggregate, recreated.getColumn("g").getAggregationType());
        checkColumn(recreated.getColumn("g"), descriptor, true);

        for (String input : List.of(" VALUES (1, NULL), (2, DEFAULT)", " (id) VALUES (3)",
                " SELECT id, g FROM " + name)) {
            String plan = UtFrameUtils.getFragmentPlan(context, "INSERT INTO " + copy + input);
            assertTrue(plan.contains("OLAP TABLE SINK"), plan);
        }
        String scan = UtFrameUtils.getFragmentPlan(context, "SELECT HEX(ST_AsBinary(g)) FROM " + name);
        assertTrue(scan.contains("PREAGGREGATION: OFF"), scan);
    }

    private static void checkGeoColumns(List<Column> columns) {
        assertEquals(List.of("id", "location", "shape", "custom_shape", "optional_location", "optional_shape"),
                columns.stream().map(Column::getName).toList());
        GeoTypeDescriptor geog = new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326);
        checkColumn(columns.get(1), geog, false);
        checkColumn(columns.get(2), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857), false);
        checkColumn(columns.get(3), new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null), false);
        checkColumn(columns.get(4), geog, true);
        checkColumn(columns.get(5), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:3857", 3857), true);
    }

    private static void checkColumn(Column column, GeoTypeDescriptor descriptor, boolean nullable) {
        GeoType type = assertInstanceOf(GeoType.class, column.getType());
        assertFalse(type.isSupported());
        assertFalse(column.isKey());
        assertEquals(nullable, column.isAllowNull());
        assertEquals(nullable, column.toThrift().isIs_allow_null());
        assertNull(column.getDefaultValue());
        assertEquals(descriptor, type.getGeoDescriptor());
        assertEquals(descriptor, assertInstanceOf(GeoType.class,
                TypeDeserializer.fromThrift(column.toThrift().getType_desc())).getGeoDescriptor());
        Column restored = Column.fromProto(column.toProto());
        assertEquals(nullable, restored.isAllowNull());
        assertEquals(descriptor, assertInstanceOf(GeoType.class, restored.getType()).getGeoDescriptor());
    }

    @ParameterizedTest
    @ValueSource(strings = {"shared_nothing", "shared_data"})
    void rejectsWhenGateIsClosed(String mode) {
        setRunMode(mode);
        Config.enable_experimental_geo_table = false;
        for (String type : List.of("GEOGRAPHY", "GEOMETRY('EPSG:03857')")) {
            for (String modifier : List.of("", " NOT NULL")) {
                for (String keys : List.of(DUPLICATE, UNIQUE)) {
                    String definition = " rejected (id BIGINT NOT NULL, g " + type + modifier + ")" + keys + REPLICATION;
                    rejectCreate(AnalysisException.class, "CREATE TABLE" + definition, "Unsupported data type: " + type);
                    rejectCreate(AnalysisException.class, "CREATE TEMPORARY TABLE" + definition,
                            "Unsupported data type: " + type);
                }
            }
        }
        rejectAnalysis("CREATE TEMPORARY TABLE rejected AS SELECT 1 AS id, CAST(NULL AS GEOGRAPHY) AS g",
                "Unsupported data type: GEOGRAPHY");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "(id BIGINT NOT NULL, g GEOGRAPHY) PRIMARY KEY(id) DISTRIBUTED BY HASH(id)"
                    + " | require a DUPLICATE KEY, AGGREGATE KEY, or UNIQUE KEY table",
            "(g GEOGRAPHY, id BIGINT) UNIQUE KEY(g) DISTRIBUTED BY HASH(g) | Invalid data type of key column 'g'",
            "(id BIGINT, g GEOGRAPHY) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) ORDER BY(g) | same with key columns",
            "(id BIGINT, g GEOGRAPHY REPLACE_IF_NOT_NULL) UNIQUE KEY(id) DISTRIBUTED BY HASH(id)"
                    + " | should not specify aggregate type",
            "(id BIGINT, g GEOGRAPHY NOT NULL DEFAULT NULL) UNIQUE KEY(id) DISTRIBUTED BY HASH(id)"
                    + " | Invalid default value for 'g'",
            "(g GEOGRAPHY NOT NULL, id BIGINT) DUPLICATE KEY(g) DISTRIBUTED BY HASH(id) | Invalid data type of key column 'g'",
            "(id BIGINT, g GEOGRAPHY) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) ORDER BY(g) | Sort key column[g]",
            "(id BIGINT, g GEOGRAPHY) DUPLICATE KEY(id) PARTITION BY (g) DISTRIBUTED BY HASH(id) | Invalid partition column 'g'",
            "(id BIGINT, g GEOGRAPHY, INDEX idx(g) USING BITMAP) DUPLICATE KEY(id) | is not supported in bitmap index",
            "(id BIGINT, g GEOGRAPHY NOT NULL DEFAULT NULL) DUPLICATE KEY(id) | Invalid default value for 'g'",
            "(id BIGINT, g GEOMETRY('EPSG:3857') NOT NULL DEFAULT (NULL)) DUPLICATE KEY(id) | only support DEFAULT NULL",
            "(id BIGINT, g GEOGRAPHY NOT NULL DEFAULT 'x') DUPLICATE KEY(id) | only support DEFAULT NULL",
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
            rejectCreate(AnalysisException.class, "CREATE TEMPORARY TABLE rejected " + definition + REPLICATION, message);
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "GEOGRAPHY | should specify aggregate type",
            "GEOGRAPHY SUM | Invalid aggregate function 'SUM' for 'g'",
            "GEOGRAPHY MIN | Invalid aggregate function 'MIN' for 'g'",
            "GEOGRAPHY MAX | Invalid aggregate function 'MAX' for 'g'",
            "GEOGRAPHY HLL_UNION | Invalid aggregate function 'HLL_UNION' for 'g'",
            "GEOGRAPHY BITMAP_UNION | Invalid aggregate function 'BITMAP_UNION' for 'g'",
            "GEOGRAPHY PERCENTILE_UNION | Invalid aggregate function 'PERCENTILE_UNION' for 'g'",
            "GEOGRAPHY avg(INT) | return type is not compatible",
            "GEOGRAPHY REPLACE NOT NULL DEFAULT NULL | Invalid default value for 'g'",
            "GEOMETRY('EPSG:3857') REPLACE NOT NULL DEFAULT NULL | Invalid default value for 'g'",
            "GEOGRAPHY REPLACE_IF_NOT_NULL NOT NULL DEFAULT NULL | Invalid default value for 'g'",
            "GEOMETRY('EPSG:3857') REPLACE_IF_NOT_NULL NOT NULL DEFAULT NULL | Invalid default value for 'g'",
            "BIGINT REPLACE_IF_NOT_NULL NOT NULL DEFAULT NULL | Invalid default value for 'g'",
            "GEOMETRY('EPSG:3857') REPLACE DEFAULT 'x' | only support DEFAULT NULL",
            "GEOGRAPHY REPLACE_IF_NOT_NULL DEFAULT 'x' | only support DEFAULT NULL",
            "GEOMETRY('EPSG:3857') REPLACE_IF_NOT_NULL DEFAULT 'x' | only support DEFAULT NULL",
            "GEOGRAPHY REPLACE DEFAULT 'x' | only support DEFAULT NULL",
            "GEOGRAPHY REPLACE AS ST_GeogFromText('POINT (1 2)') | Generated columns cannot",
            "ARRAY<GEOGRAPHY> REPLACE | Nested GEO columns"
    })
    void rejectsUnsupportedNativeGeoAggregateColumns(String column, String message) {
        rejectCreate(AnalysisException.class, "CREATE TABLE rejected (id BIGINT, g " + column + ")"
                + AGGREGATE + HASH + REPLICATION, message);
    }

    @Test
    void rejectsUnsupportedNativeGeoAggregateRoles() {
        String create = "CREATE TABLE rejected (id BIGINT, g GEOGRAPHY REPLACE)" + AGGREGATE;
        rejectCreate(AnalysisException.class, "CREATE TABLE rejected (g GEOGRAPHY, id BIGINT SUM)"
                + " AGGREGATE KEY(g) DISTRIBUTED BY HASH(g)" + REPLICATION, "Invalid data type of key column 'g'");
        rejectCreate(AnalysisException.class, create + HASH + " ORDER BY(g)" + REPLICATION, "same with key columns");
        rejectCreate(AnalysisException.class, create + " PARTITION BY (g)" + HASH + REPLICATION, "partition column");
        rejectCreate(DdlException.class, create + " DISTRIBUTED BY HASH(g)" + REPLICATION,
                "Distribution column[g] is not key column");
        rejectCreate(AnalysisException.class, "CREATE TABLE rejected (id BIGINT, g GEOGRAPHY REPLACE,"
                + " INDEX idx(g) USING BITMAP)" + AGGREGATE + HASH + REPLICATION, "is not supported in bitmap index");
        Config.enable_experimental_geo_table = false;
        rejectCreate(AnalysisException.class, create + HASH + REPLICATION, "Unsupported data type: GEOGRAPHY");
    }

    @Test
    void analyzesTemporaryNativeGeoAggregateTable() throws Exception {
        for (String mode : List.of("shared_nothing", "shared_data")) {
            setRunMode(mode);
            CreateTemporaryTableStmt stmt = assertInstanceOf(CreateTemporaryTableStmt.class,
                    UtFrameUtils.parseStmtWithNewParser("CREATE TEMPORARY TABLE temp_agg"
                            + " (id BIGINT, g GEOGRAPHY REPLACE NOT NULL,"
                            + " m GEOMETRY('EPSG:3857') REPLACE_IF_NOT_NULL NOT NULL)"
                            + AGGREGATE + HASH + REPLICATION, context));
            assertEquals(context.getSessionId(), stmt.getSessionId());
            assertEquals(KeysType.AGG_KEYS, stmt.getKeysDesc().getKeysType());
            assertEquals(AggregateType.REPLACE, stmt.getColumns().get(1).getAggregationType());
            assertFalse(stmt.getColumns().get(1).isAllowNull());
            assertTrue(stmt.getColumns().get(2).isAllowNull());
        }
    }

    @Test
    void rejectsUnsupportedOperationsOnNativeGeoAggregateTable() throws Exception {
        String def = " (id BIGINT NOT NULL, n BIGINT SUM, g GEOGRAPHY REPLACE, m GEOMETRY('EPSG:3857') REPLACE)"
                + AGGREGATE + HASH;
        sql.withTable("CREATE TABLE agg_geo_source" + def + REPLICATION);
        OlapTable source = assertInstanceOf(OlapTable.class, table("agg_geo_source"));
        assertEquals(AggregateType.SUM, source.getColumn("n").getAggregationType());
        checkColumn(source.getColumn("g"), new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326), true);
        checkColumn(source.getColumn("m"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:3857", 3857), true);
        rejectCreate(DdlException.class, "CREATE TABLE rejected" + def + " ROLLUP (geo_rollup (id,g))" + REPLICATION,
                "Native GEO columns are not supported in rollups");
        rejectAnalysis("CREATE TABLE rejected LIKE agg_geo_source", "CREATE TABLE LIKE does not support native GEO columns");
        rejectAnalysis("CREATE TABLE rejected" + AGGREGATE + HASH + " AS SELECT id, g FROM agg_geo_source",
                "CTAS does not support AGG_KEYS table");
        alter("ALTER TABLE agg_geo_source ADD COLUMN extra INT SUM");
        assertEquals(AggregateType.SUM, source.getColumn("extra").getAggregationType());
        rejectAnalysis("CREATE MATERIALIZED VIEW rejected" + HASH
                        + " REFRESH MANUAL" + REPLICATION + " AS SELECT id, g FROM agg_geo_source",
                "GEOGRAPHY/GEOMETRY types are not supported as materialized view columns");
        for (String value : List.of("ST_GeomFromText('POINT (1 2)', 'EPSG:03857')", "ST_GeogFromText('POINT (1 2)')")) {
            SemanticException error = assertThrows(SemanticException.class, () -> UtFrameUtils.getFragmentPlan(context,
                    "INSERT INTO agg_geo_source (id, m) SELECT 1, " + value));
            assertTrue(error.getMessage().contains("native geo assignments require identical types"), error::getMessage);
        }
    }

    @Test
    void altersNativeGeoAggregateValueColumns() throws Exception {
        sql.withTable("CREATE TABLE agg_geo_alter (id BIGINT NOT NULL, g GEOGRAPHY REPLACE NOT NULL)"
                + AGGREGATE + HASH + REPLICATION);
        OlapTable table = (OlapTable) table("agg_geo_alter");
        String alter = "ALTER TABLE agg_geo_alter ";
        Column required = table.getBaseColumn("g");
        alter(alter + "MODIFY COLUMN g GEOGRAPHY REPLACE NOT NULL COMMENT 'required'");
        assertFalse(table.getBaseColumn("g").isAllowNull());
        assertEquals(required.getColumnId(), table.getBaseColumn("g").getColumnId());
        assertEquals(required.getUniqueId(), table.getBaseColumn("g").getUniqueId());
        assertEquals("required", table.getBaseColumn("g").getComment());

        alter(alter + "ADD COLUMN p GEOGRAPHY REPLACE DEFAULT NULL");
        alter(alter + "ADD COLUMN (q GEOGRAPHY REPLACE_IF_NOT_NULL, m GEOMETRY('EPSG:3857') REPLACE,"
                + " n GEOMETRY('EPSG:03857') REPLACE_IF_NOT_NULL DEFAULT NULL)");
        for (String name : List.of("p", "q", "m", "n")) {
            assertTrue(table.getBaseColumn(name).isAllowNull(), name);
        }
        rejectAnalysis(alter + "ADD COLUMN p1 GEOGRAPHY REPLACE NOT NULL", "must be nullable");
        rejectAnalysis(alter + "ADD COLUMN (extra INT SUM, p1 GEOMETRY('EPSG:3857') REPLACE_IF_NOT_NULL NOT NULL)",
                "must be nullable");
        rejectAnalysis(alter + "ADD COLUMN p1 GEOGRAPHY SUM", "Invalid aggregate function 'SUM'");
        rejectAnalysis(alter + "ADD COLUMN p1 GEOGRAPHY REPLACE DEFAULT 'x'", "only support DEFAULT NULL");
        rejectAnalysis(alter + "MODIFY COLUMN g GEOGRAPHY REPLACE NOT NULL DEFAULT NULL", "Invalid default value");
        rejectAlter(alter + "MODIFY COLUMN p GEOGRAPHY REPLACE NOT NULL", "Can not change from nullable to non-nullable");
        rejectAlter(alter + "MODIFY COLUMN p GEOGRAPHY REPLACE_IF_NOT_NULL", "Can not change aggregation type");
        rejectAlter(alter + "MODIFY COLUMN m GEOMETRY('EPSG:03857') REPLACE",
                "Can not change GEOMETRY('EPSG:3857') to GEOMETRY('EPSG:03857')");
        assertNull(table.getBaseColumn("extra"));
        assertNull(table.getBaseColumn("p1"));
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

    @Test
    void rejectsNativeGeoInExternalTables() {
        String message = "Native GEO columns require an internal OLAP table";
        rejectAnalysis("CREATE TABLE rejected (id BIGINT, g GEOGRAPHY) ENGINE=mysql", message);
        rejectAnalysis("CREATE EXTERNAL TABLE rejected (id BIGINT, g GEOGRAPHY)" + DUPLICATE, message);
    }

    @ParameterizedTest
    @ValueSource(strings = {"shared_nothing", "shared_data"})
    void analyzesTemporaryNativeGeoColumns(String mode) throws Exception {
        setRunMode(mode);
        CreateTemporaryTableStmt stmt = assertInstanceOf(CreateTemporaryTableStmt.class,
                UtFrameUtils.parseStmtWithNewParser(CREATE_TEMPORARY.formatted("temporary_geo"), context));
        assertEquals(context.getSessionId(), stmt.getSessionId());
        checkGeoColumns(stmt.getColumns());
    }

    @Test
    void analyzesTemporaryNativeGeoCtas() throws Exception {
        sql.withTable(CREATE.formatted("temporary_ctas_source"));
        for (String mode : List.of("shared_nothing", "shared_data")) {
            setRunMode(mode);
            CreateTemporaryTableAsSelectStmt ctas = assertInstanceOf(CreateTemporaryTableAsSelectStmt.class,
                    UtFrameUtils.parseStmtWithNewParser("CREATE TEMPORARY TABLE temporary_ctas" + DUPLICATE
                            + " AS SELECT id, location, shape, custom_shape, optional_location, optional_shape "
                            + "FROM temporary_ctas_source", context));
            CreateTemporaryTableStmt target = assertInstanceOf(CreateTemporaryTableStmt.class, ctas.getCreateTableStmt());
            assertEquals(context.getSessionId(), target.getSessionId());
            List<Column> source = table("temporary_ctas_source").getBaseSchema();
            assertFalse(ctas.getQueryStatement().getQueryRelation().getRelationFields().getAllFields().get(1).isNullable());
            assertEquals(source.stream().map(Column::getType).toList(),
                    target.getColumns().stream().map(Column::getType).toList());
            assertTrue(target.getColumns().subList(1, source.size()).stream().allMatch(Column::isAllowNull));
        }
    }

    @Test
    void rejectsAlterOfTemporaryNativeGeoTable() throws Exception {
        sql.withTemporaryTable(CREATE_TEMPORARY.formatted("temporary_geo_alter"));
        try {
            rejectAnalysis("ALTER TABLE temporary_geo_alter ADD COLUMN ordinary INT",
                    "temporary table doesn't support alter table statement");
        } finally {
            sql.dropTemporaryTable("temporary_geo_alter", true);
        }
    }

    @Test
    void analyzesNativeGeoColumnsInSharedData() throws Exception {
        setRunMode("shared_data");
        CreateTableStmt statement = (CreateTableStmt) UtFrameUtils.parseStmtWithNewParser(
                CREATE.formatted("lake_locations"), context);
        checkGeoColumns(statement.getColumns());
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
        rejectAnalysis("CREATE TEMPORARY TABLE rejected LIKE geo_source",
                "CREATE TABLE LIKE does not support native GEO columns");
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
        checkColumn(altered.getBaseColumn("g"), new GeoTypeDescriptor(GEOGRAPHY, SPHERICAL, "OGC:CRS84", 4326), true);
        checkColumn(altered.getBaseColumn("shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:3857", 3857), true);
        checkColumn(altered.getBaseColumn("local_shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "LOCAL:CITY", null), true);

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
        checkColumn(altered.getBaseColumn("shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857), true);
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

        String modify = "ALTER TABLE geo_reject MODIFY COLUMN ";
        rejectAlter(modify + "id GEOGRAPHY NULL", "No key column left. index[geo_reject]");
        rejectAlter(modify + "location GEOMETRY('OGC:CRS84')",
                "Can not change GEOGRAPHY to GEOMETRY('OGC:CRS84')");
        rejectAlter(modify + "shape GEOGRAPHY", "Can not change GEOMETRY('EPSG:03857') to GEOGRAPHY");
        rejectAlter(modify + "shape GEOMETRY('EPSG:3857')",
                "Can not change GEOMETRY('EPSG:03857') to GEOMETRY('EPSG:3857')");
        rejectAlter(modify + "shape GEOMETRY('EPSG:4326')",
                "Can not change GEOMETRY('EPSG:03857') to GEOMETRY('EPSG:4326')");
        rejectAlter(modify + "shape VARBINARY",
                "Can not change GEOMETRY('EPSG:03857') to VARBINARY(" + TypeFactory.getOlapMaxVarcharLength() + ")");
        rejectAlter(modify + "shape VARCHAR(100)", "Can not change GEOMETRY('EPSG:03857') to VARCHAR(100)");
        rejectAnalysis(modify + "shape INT AS (id + 1)",
                "Illegal expression type for Generated Column Column Type: INT, Expression Type: BIGINT");
        rejectAlter(modify + "shape BIGINT AS (id + 1)", "Can not modify a non-generated column to a generated column");
        rejectAnalysis("ALTER TABLE geo_reject MODIFY COLUMN shape GEOMETRY('EPSG:03857') DEFAULT 'x'",
                "only support DEFAULT NULL");
        assertTrue(show("SHOW ALTER TABLE COLUMN WHERE TableName = 'geo_reject'").isEmpty());

        Config.enable_experimental_geo_table = false;
        rejectAnalysis("ALTER TABLE geo_reject ADD COLUMN g GEOGRAPHY", "Unsupported data type: GEOGRAPHY");
        rejectAnalysis("ALTER TABLE geo_reject MODIFY COLUMN location GEOGRAPHY", "Unsupported data type: GEOGRAPHY");
        alter("ALTER TABLE geo_reject ADD COLUMN ordinary INT");
        assertNull(table("geo_reject").getColumn("g"));
        checkColumn(table("geo_reject").getColumn("shape"), new GeoTypeDescriptor(GEOMETRY, PLANAR, "EPSG:03857", 3857), false);
    }

    @Test
    void alterKeepsNativeGeoNullability() throws Exception {
        sql.withTable("CREATE TABLE geo_nullability (id BIGINT NOT NULL, g GEOGRAPHY NOT NULL, p GEOGRAPHY)"
                + DUPLICATE + REPLICATION);
        OlapTable table = (OlapTable) table("geo_nullability");
        int uid = table.getBaseColumn("g").getUniqueId();
        rejectAnalysis("ALTER TABLE geo_nullability ADD COLUMN (v INT, n GEOGRAPHY NOT NULL)", "must be nullable");
        rejectAlter("ALTER TABLE geo_nullability MODIFY COLUMN p GEOGRAPHY NOT NULL",
                "Can not change from nullable to non-nullable");
        assertTrue(show("SHOW ALTER TABLE COLUMN WHERE TableName = 'geo_nullability'").isEmpty());
        assertTrue(table.getBaseColumn("p").isAllowNull());
        rejectAnalysis("ALTER TABLE geo_nullability MODIFY COLUMN g GEOGRAPHY NOT NULL DEFAULT NULL",
                "Invalid default value for 'g'");

        alter("ALTER TABLE geo_nullability MODIFY COLUMN g GEOGRAPHY NOT NULL COMMENT 'required'");
        alter("ALTER TABLE geo_nullability MODIFY COLUMN p GEOGRAPHY COMMENT 'optional'");
        alter("ALTER TABLE geo_nullability ADD COLUMN v INT");
        alter("ALTER TABLE geo_nullability DROP COLUMN v");
        Column required = table.getBaseColumn("g");
        assertFalse(required.isAllowNull());
        assertEquals(uid, required.getUniqueId());
        assertEquals("required", required.getComment());
        assertTrue(table.getBaseColumn("p").isAllowNull());
        assertEquals("optional", table.getBaseColumn("p").getComment());
    }

    private static void alter(String ddl) throws Exception {
        AlterTableStmt statement = (AlterTableStmt) UtFrameUtils.parseStmtWithNewParser(ddl, context);
        context.getGlobalStateMgr().getLocalMetastore().alterTable(context, statement);
    }

    private static void rejectAlter(String ddl, String message) {
        AlterJobException exception = assertThrows(AlterJobException.class, () -> alter(ddl));
        assertEquals(message, exception.getMessage());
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
