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

package com.starrocks.common.util;

import com.starrocks.catalog.Column;
import com.starrocks.common.Config;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.type.ArrayType;
import com.starrocks.type.GeoType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class UtilTest {

    @Test
    void schemaHashPreservesExistingEncoding() {
        Column id = new Column("id", IntegerType.BIGINT);
        id.setIsKey(true);
        List<Column> columns = List.of(id, new Column("name", TypeFactory.createVarcharType(16)));
        assertEquals(100529038, Util.schemaHash(7, columns, Set.of("name"), 0.01));
    }

    @Test
    void geoSchemaHashUsesCanonicalCrsWithEitherGateSetting() {
        boolean previousGate = Config.enable_experimental_geo_table;
        try {
            Config.enable_experimental_geo_table = true;
            int geography = geoHash(GeoType.createGeographyType("OGC:CRS84"));
            int epsg = geoHash(GeoType.createGeometryType("EPSG:3857"));
            int custom = geoHash(GeoType.createGeometryType("Local:City"));
            assertEquals(epsg, geoHash(GeoType.createGeometryType("epsg:3857")));
            assertNotEquals(epsg, geoHash(GeoType.createGeometryType("EPSG:03857")));
            assertEquals(custom, geoHash(GeoType.createGeometryType("LOCAL:CITY")));
            assertNotEquals(custom, geoHash(GeoType.createGeometryType("LOCAL:TOWN")));

            Config.enable_experimental_geo_table = false;
            assertEquals(geography, geoHash(GeoType.createGeographyType("OGC:CRS84")));
            assertEquals(epsg, geoHash(GeoType.createGeometryType("EPSG:3857")));
            assertEquals(custom, geoHash(GeoType.createGeometryType("LOCAL:CITY")));
        } finally {
            Config.enable_experimental_geo_table = previousGate;
        }
    }

    @Test
    void geoColumnGateRejectsNestedGeo() {
        Type geo = GeoType.createGeographyType("OGC:CRS84");
        Type nested = new ArrayType(geo);
        List<Column> geoColumns = List.of(new Column("g", geo));
        boolean previousGate = Config.enable_experimental_geo_table;
        try {
            Config.enable_experimental_geo_table = true;
            assertTrue(Util.checkColumnSupported(geoColumns));
            assertFalse(Util.checkTypeSupported(geo));
            assertFalse(Util.checkTypeSupported(nested));
            assertThrows(SemanticException.class, () -> Util.checkColumnSupported(List.of(new Column("g", nested))));

            Config.enable_experimental_geo_table = false;
            assertThrows(SemanticException.class, () -> Util.checkColumnSupported(geoColumns));
        } finally {
            Config.enable_experimental_geo_table = previousGate;
        }
    }

    private static int geoHash(Type type) {
        return Util.schemaHash(0, List.of(new Column("g", type)), null, 0);
    }

    @Test
    public void testGetResultForUrl() {
        Assertions.assertThrows(Exception.class,
                () -> Util.getResultForUrl("http://127.0.0.1:23/invalid", null, 1000, 1000));
    }


    @Test
    public void returnsFalseWhenInputIsNull() {
        assertFalse(Util.stringToBool(null));
    }

    @Test
    public void returnsFalseWhenInputIsEmpty() {
        assertFalse(Util.stringToBool(""));
    }

    @Test
    public void returnsFalseWhenInputIsWhitespace() {
        assertFalse(Util.stringToBool("   "));
    }

    @Test
    public void returnsTrueWhenInputIsTrueIgnoringCase() {
        assertTrue(Util.stringToBool("TRUE"));
        assertTrue(Util.stringToBool("true"));
        assertTrue(Util.stringToBool("TrUe"));
    }

    @Test
    public void returnsTrueWhenInputIsOne() {
        assertTrue(Util.stringToBool("1"));
    }

    @Test
    public void returnsFalseWhenInputIsZero() {
        assertFalse(Util.stringToBool("0"));
    }

    @Test
    public void returnsFalseWhenInputIsFalseIgnoringCase() {
        assertFalse(Util.stringToBool("FALSE"));
        assertFalse(Util.stringToBool("false"));
        assertFalse(Util.stringToBool("FaLsE"));
    }

    @Test
    public void returnsTrueWhenInputHasTrailingWhitespace() {
        assertTrue(Util.stringToBool("true   "));
        assertTrue(Util.stringToBool("1   "));
    }

    @Test
    public void returnsFalseWhenInputIsInvalid() {
        assertFalse(Util.stringToBool("invalid"));
        assertFalse(Util.stringToBool("yes"));
        assertFalse(Util.stringToBool("no"));
    }
}
