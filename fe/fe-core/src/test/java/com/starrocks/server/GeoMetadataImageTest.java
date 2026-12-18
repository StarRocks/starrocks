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

package com.starrocks.server;

import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.HashDistributionInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.SinglePartitionInfo;
import com.starrocks.catalog.View;
import com.starrocks.common.Config;
import com.starrocks.common.io.Text;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.ast.CreateMaterializedViewStatement;
import com.starrocks.sql.ast.CreateViewStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TStorageType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.GeoType;
import com.starrocks.type.GeoTypeDescriptor;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

class GeoMetadataImageTest {
    private static final long IMAGE_ID = 42;

    @TempDir
    Path directory;

    private String previousMetaDir;
    private String previousPluginDir;
    private boolean previousAsyncReload;
    private GlobalStateMgr state;
    private MockedStatic<GlobalStateMgr> globalState;
    private Path imageDirectory;
    private Path imageFile;
    private Path checksumFile;

    @BeforeEach
    void setUp() throws Exception {
        previousMetaDir = Config.meta_dir;
        previousPluginDir = Config.plugin_dir;
        previousAsyncReload = Config.enable_mv_post_image_reload_cache;
        Config.meta_dir = directory.resolve("meta").toString();
        Config.plugin_dir = directory.resolve("plugins").toString();
        Config.enable_mv_post_image_reload_cache = false;
        imageDirectory = directory.resolve("image/v2");
        Files.createDirectories(imageDirectory);
        imageFile = imageDirectory.resolve("image." + IMAGE_ID);
        checksumFile = imageDirectory.resolve("checksum." + IMAGE_ID);
        state = new GlobalStateMgr(new NodeMgr());
        globalState = mockStatic(GlobalStateMgr.class);
        globalState.when(GlobalStateMgr::getCurrentState).thenAnswer(invocation -> state);
        globalState.when(GlobalStateMgr::getServingState).thenAnswer(invocation -> state);
        globalState.when(GlobalStateMgr::getImageDirPath).thenReturn(imageDirectory.getParent().toString());
    }

    @AfterEach
    void tearDown() {
        globalState.close();
        Config.meta_dir = previousMetaDir;
        Config.plugin_dir = previousPluginDir;
        Config.enable_mv_post_image_reload_cache = previousAsyncReload;
    }

    @ParameterizedTest
    @EnumSource(value = PrimitiveType.class, names = {"GEOGRAPHY", "GEOMETRY"})
    void testFullImagePreservesConcreteDescriptor(PrimitiveType kind) throws Exception {
        ScalarType original = writeImage(kind);
        assertChecksumMatches();
        loadIntoFreshState();
        assertEquals(original.getGeoDescriptor(), loadedType().getGeoDescriptor());
        assertEquals(kind, loadedType().getPrimitiveType());
        assertEquals(IMAGE_ID, state.getImageJournalId());
        assertEquals(IMAGE_ID, state.getReplayedJournalId());
    }

    @Test
    void testNativeTableImagePreservesGeoColumns() throws Exception {
        Database db = new Database(10001, "geo_image");
        state.getLocalMetastore().unprotectCreateDb(db);
        Column id = new Column("id", IntegerType.INT, false);
        id.setIsKey(true);
        List<Column> columns = List.of(id,
                new Column("g", GeoType.createGeographyType("OGC:CRS84"), true),
                new Column("p", GeoType.createGeometryType("LOCAL:CITY"), true));
        OlapTable table = new OlapTable(10002, "places", columns, KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new HashDistributionInfo(1, List.of(id)));
        table.setBaseIndexMetaId(10003);
        table.setIndexMeta(10003, "places", columns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        db.registerTableUnlocked(table);

        state.saveImage(new ImageWriter(imageDirectory.toString(), IMAGE_ID), imageFile.toFile());
        assertChecksumMatches();
        loadIntoFreshState();
        OlapTable loaded = assertInstanceOf(OlapTable.class, state.getLocalMetastore().getTable("geo_image", "places"));
        assertEquals(columns, loaded.getFullSchema());
        for (Column column : columns.subList(1, columns.size())) {
            GeoType type = assertInstanceOf(GeoType.class, loaded.getColumn(column.getName()).getType());
            assertEquals(((GeoType) column.getType()).getGeoDescriptor(), type.getGeoDescriptor());
            assertTrue(loaded.getColumn(column.getName()).isAllowNull());
        }
    }

    @ParameterizedTest
    @EnumSource(value = PrimitiveType.class, names = {"GEOGRAPHY", "GEOMETRY"})
    void testImageRestoresGeoArrayInViewSql(PrimitiveType kind) throws Exception {
        boolean geometry = kind == PrimitiveType.GEOMETRY;
        String constructor = geometry ? "ST_GeomFromText('POINT (1 2)', 'EPSG:03857')"
                : "ST_GeogFromText('POINT (1 2)')";
        String expectedSql = geometry
                ? "SELECT cardinality(ARRAY<GEOMETRY('EPSG:03857')>["
                        + "st_geomfromtext('POINT (1 2)', 'EPSG:03857')]) AS `n`"
                : "SELECT cardinality(ARRAY<GEOGRAPHY>[st_geogfromtext('POINT (1 2)')]) AS `n`";
        GeoTypeDescriptor expected = geometry
                ? new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOMETRY,
                        GeoTypeDescriptor.EdgeAlgorithm.PLANAR, "EPSG:03857", 3857)
                : new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOGRAPHY,
                        GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL, "OGC:CRS84", 4326);

        Database db = new Database(10001, "geo_image");
        state.getLocalMetastore().unprotectCreateDb(db);
        ConnectContext context = new ConnectContext(null);
        context.setGlobalStateMgr(state);
        context.setDatabase(db.getFullName());
        long sqlMode = context.getSessionVariable().getSqlMode();
        CreateViewStmt create = (CreateViewStmt) SqlParser.parseSingleStatement(
                "CREATE VIEW v_geo AS SELECT cardinality([" + constructor + "]) AS n", sqlMode);
        Analyzer.analyze(create, context);
        String savedSql = create.getInlineViewDef();
        assertEquals(expectedSql, savedSql);
        View view = new View(10002, "v_geo", create.getColumns());
        view.setInlineViewDefWithSqlMode(savedSql, sqlMode);
        db.registerTableUnlocked(view);

        state.saveImage(new ImageWriter(imageDirectory.toString(), IMAGE_ID), imageFile.toFile());
        assertChecksumMatches();
        loadIntoFreshState();
        context.setGlobalStateMgr(state);
        View loaded = assertInstanceOf(View.class, state.getLocalMetastore().getTable("geo_image", "v_geo"));
        assertEquals(savedSql, loaded.getInlineViewDef());
        QueryStatement query = loaded.getQueryStatement();
        Analyzer.analyze(query, context);
        ArrayExpr array = assertInstanceOf(ArrayExpr.class, query.getQueryRelation().getOutputExpression().get(0)
                .getChild(0));
        GeoType item = assertInstanceOf(GeoType.class, ((ArrayType) array.getType()).getItemType());
        assertEquals(kind, item.getPrimitiveType());
        assertEquals(expected, item.getGeoDescriptor());
        assertEquals(item, array.getChild(0).getType());
        QueryStatement read = (QueryStatement) SqlParser.parseSingleStatement("SELECT n FROM v_geo", sqlMode);
        Analyzer.analyze(read, context);
    }

    @Test
    void testImageRestoresGeoArrayInMaterializedViewRefreshSql() throws Exception {
        Database db = new Database(10001, "geo_image");
        state.getLocalMetastore().unprotectCreateDb(db);
        Column id = new Column("id", IntegerType.INT, false);
        id.setIsKey(true);
        Column wkt = new Column("wkt", new VarcharType(80), true);
        List<Column> sourceColumns = List.of(id, wkt);
        var source = new OlapTable(10002, "src", sourceColumns, KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new HashDistributionInfo(1, List.of(id)));
        source.setBaseIndexMetaId(10004);
        source.setIndexMeta(10004, "src", sourceColumns, 0, 0, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        db.registerTableUnlocked(source);
        ConnectContext context = new ConnectContext(null);
        context.setGlobalStateMgr(state);
        context.setDatabase(db.getFullName());
        long sqlMode = context.getSessionVariable().getSqlMode();
        String originalSql = "SELECT id, cardinality([ST_GeomFromText(wkt, 'EPSG:03857')]) AS n FROM src";
        String expectedSql = "SELECT `geo_image`.`src`.`id`, cardinality(ARRAY<GEOMETRY('EPSG:03857')>["
                + "st_geomfromtext(`geo_image`.`src`.`wkt`, 'EPSG:03857')]) AS `n`\nFROM `geo_image`.`src`";
        var create = (CreateMaterializedViewStatement) SqlParser.parseSingleStatement(
                "CREATE MATERIALIZED VIEW mv_geo DISTRIBUTED BY HASH(id) BUCKETS 1 REFRESH DEFERRED MANUAL "
                        + "PROPERTIES('replication_num'='1') AS " + originalSql, sqlMode);
        Analyzer.analyze(create, context);
        List<Column> columns = create.getMvColumnItems();
        var mv = new MaterializedView(10003, db.getId(), "mv_geo", columns, create.getKeysType(),
                new SinglePartitionInfo(), new HashDistributionInfo(1, List.of(columns.get(0))),
                new MaterializedView.MvRefreshScheme());
        mv.setBaseIndexMetaId(10005);
        mv.setIndexMeta(10005, "mv_geo", columns, 0, 0, (short) 1, TStorageType.COLUMN, create.getKeysType());
        mv.setBaseTableInfos(create.getBaseTableInfos());
        mv.setOriginalDBName(db.getFullName());
        mv.setViewDefineSql(create.getInlineViewDef());
        mv.setSimpleDefineSql(create.getSimpleViewDef());
        mv.setOriginalViewDefineSql(create.getOriginalViewDefineSql());
        db.registerTableUnlocked(mv);

        state.saveImage(new ImageWriter(imageDirectory.toString(), IMAGE_ID), imageFile.toFile());
        assertChecksumMatches();
        loadIntoFreshState();
        context.setGlobalStateMgr(state);

        MaterializedView loaded = assertInstanceOf(MaterializedView.class,
                state.getLocalMetastore().getTable("geo_image", "mv_geo"));
        assertEquals(originalSql, loaded.getOriginalViewDefineSql());
        assertEquals(create.getSimpleViewDef(), loaded.getSimpleDefineSql());
        assertEquals(expectedSql, loaded.getViewDefineSql());
        assertEquals("insert overwrite `mv_geo` " + expectedSql, loaded.getTaskDefinition());
        QueryStatement query = (QueryStatement) SqlParser.parseSingleStatement(loaded.getViewDefineSql(), sqlMode);
        Analyzer.analyze(query, context);
        var cardinality = query.getQueryRelation().getOutputExpression().get(1);
        ArrayExpr array = assertInstanceOf(ArrayExpr.class, cardinality.getChild(0));
        GeoType item = assertInstanceOf(GeoType.class, ((ArrayType) array.getType()).getItemType());
        assertEquals(new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOMETRY,
                GeoTypeDescriptor.EdgeAlgorithm.PLANAR, "EPSG:03857", 3857), item.getGeoDescriptor());
        assertEquals(item, array.getChild(0).getType());
        assertEquals(PrimitiveType.INT, loaded.getColumn("n").getType().getPrimitiveType());
    }

    @ParameterizedTest
    @EnumSource(value = PrimitiveType.class, names = {"GEOGRAPHY", "GEOMETRY"})
    void testFullImageLegacyMissingRemainsUnresolvedAfterCheckpoint(PrimitiveType kind) throws Exception {
        ScalarType original = writeImage(kind);
        replaceType(original, GsonUtils.GSON.toJson(new ScalarType(kind), Type.class));
        assertChecksumMatches();
        loadIntoFreshState();
        assertEquals(kind, loadedType().getPrimitiveType());
        assertSame(ScalarType.class, loadedType().getClass());
        assertNull(loadedType().getGeoDescriptor());

        state.saveImage(new ImageWriter(imageDirectory.toString(), IMAGE_ID), imageFile.toFile());
        assertChecksumMatches();
        assertFalse(imageJson().contains("\"geo\":"));
        loadIntoFreshState();
        assertEquals(kind, loadedType().getPrimitiveType());
        assertNull(loadedType().getGeoDescriptor());
    }

    @ParameterizedTest
    @CsvSource({"GEOGRAPHY, false", "GEOMETRY, false", "GEOGRAPHY, true", "GEOMETRY, true"})
    void testImageRejectsInvalidModernDescriptor(PrimitiveType kind, boolean conflictingSrid) throws Exception {
        ScalarType original = writeImage(kind);
        JsonObject corrupted = GsonUtils.GSON.toJsonTree(original, Type.class).getAsJsonObject();
        if (conflictingSrid) {
            corrupted.getAsJsonObject("geo").addProperty("srid", -1);
        } else {
            corrupted.remove("geo");
        }
        replaceType(original, corrupted.toString());
        assertChecksumMatches();

        JsonParseException error = assertThrows(JsonParseException.class, this::loadIntoFreshState);
        String invariant = conflictingSrid ? "SRID conflicts" : "Missing GEO descriptor";
        assertTrue(error.getMessage().contains(invariant), error::getMessage);
        assertNotNull(error.getCause());
        assertNull(state.getLocalMetastore().getDb("geo_image"));
    }

    @Test
    void testTruncatedImageRejectsMissingFirstBlock() throws Exception {
        writeImage(PrimitiveType.GEOMETRY);
        assertChecksumMatches();
        byte[] completeImage = Files.readAllBytes(imageFile);
        // With no JSON body, Gson returns a null header. The existing loader rejects this with NPE,
        // before reaching checksum validation; this is distinct from a malformed GEO descriptor.
        Files.write(imageFile, Arrays.copyOf(completeImage, headerLength(completeImage)));
        NullPointerException error = assertThrows(NullPointerException.class, this::loadIntoFreshState);
        assertEquals(GlobalStateMgr.class.getName(), error.getStackTrace()[0].getClassName());
        assertEquals("loadImage", error.getStackTrace()[0].getMethodName());
        assertNull(state.getLocalMetastore().getDb("geo_image"));
    }

    @Test
    void testCompleteImageRejectsIncorrectChecksum() throws Exception {
        writeImage(PrimitiveType.GEOMETRY);
        assertChecksumMatches();
        long checksum = Long.parseLong(Files.readString(checksumFile));
        Files.writeString(checksumFile, Long.toString(checksum ^ 1L));
        IOException error = assertThrows(IOException.class, this::loadIntoFreshState);
        assertTrue(error.getMessage().startsWith("checksum mismatch!"), error.getMessage());
    }

    private ScalarType writeImage(PrimitiveType kind) throws Exception {
        GeoTypeDescriptor descriptor = kind == PrimitiveType.GEOMETRY ? GeoTypeDescriptor.geometry("EPSG:3857")
                : new GeoTypeDescriptor(GeoTypeDescriptor.LogicalType.GEOGRAPHY,
                        GeoTypeDescriptor.EdgeAlgorithm.SPHERICAL,
                        "OGC:CRS84", 4326);
        ScalarType type = new GeoType(kind, descriptor);
        Database db = new Database(10001, "geo_image");
        View view = new View(10002, "geo_view", List.of(new Column("g", type, true)));
        String sql = kind == PrimitiveType.GEOMETRY
                ? "SELECT ST_GeomFromText('POINT (1 2)', 'EPSG:3857') AS g"
                : "SELECT ST_GeogFromText('POINT (1 2)') AS g";
        view.setInlineViewDefWithSqlMode(sql, 0);
        view.setOriginalViewDef(sql);
        view.setComment("geo image view");
        view.setSecurity(true);
        db.registerTableUnlocked(view);
        state.getLocalMetastore().unprotectCreateDb(db);
        ImageWriter writer = new ImageWriter(imageDirectory.toString(), IMAGE_ID);
        state.saveImage(writer, imageFile.toFile());
        return type;
    }

    private void loadIntoFreshState() throws IOException {
        state = new GlobalStateMgr(new NodeMgr());
        state.loadImage();
    }

    private ScalarType loadedType() {
        Database db = state.getLocalMetastore().getDb("geo_image");
        assertNotNull(db);
        View view = (View) db.getTable("geo_view");
        assertNotNull(view);
        assertEquals("geo image view", view.getComment());
        assertTrue(view.isSecurity());
        assertTrue(view.getInlineViewDef().contains("POINT (1 2)"));
        return (ScalarType) view.getColumn("g").getType();
    }

    private void replaceType(ScalarType original, String replacement) throws IOException {
        byte[] bytes = Files.readAllBytes(imageFile);
        int headerLength = headerLength(bytes);
        String json = new String(bytes, headerLength, bytes.length - headerLength, StandardCharsets.UTF_8);
        String field = GsonUtils.GSON.toJson(original, Type.class);
        assertTrue(json.contains(field), json);
        assertEquals(json.indexOf(field), json.lastIndexOf(field));
        ByteArrayOutputStream changed = new ByteArrayOutputStream();
        changed.write(bytes, 0, headerLength);
        changed.write(json.replace(field, replacement).getBytes(StandardCharsets.UTF_8));
        byte[] newBytes = changed.toByteArray();
        Files.write(imageFile, newBytes);
        CRC32 crc = new CRC32();
        crc.update(newBytes);
        Files.writeString(checksumFile, Long.toString(crc.getValue()));
    }

    private String imageJson() throws IOException {
        byte[] bytes = Files.readAllBytes(imageFile);
        int headerLength = headerLength(bytes);
        return new String(bytes, headerLength, bytes.length - headerLength, StandardCharsets.UTF_8);
    }

    private static int headerLength(byte[] bytes) throws IOException {
        ByteArrayInputStream in = new ByteArrayInputStream(bytes);
        DataInputStream data = new DataInputStream(in);
        data.readInt();
        Text.readString(data);
        return bytes.length - in.available();
    }

    private void assertChecksumMatches() throws IOException {
        CRC32 crc = new CRC32();
        crc.update(Files.readAllBytes(imageFile));
        assertEquals(Long.toString(crc.getValue()), Files.readString(checksumFile));
    }
}
