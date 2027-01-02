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

package com.starrocks.connector.lance;

import com.starrocks.catalog.LanceTable;
import com.starrocks.connector.ConnectorContext;
import com.starrocks.connector.exception.StarRocksConnectorException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.starrocks.connector.lance.LanceSnapshotCache.PREFIX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LanceSnapshotCacheTest {
    private static final Map<String, String> PROPERTIES = Map.of("lance.catalog.warehouse", "/warehouse");

    @TempDir
    Path tempWarehouse;

    @Test
    void validatesOptInAndBounds() {
        assertNull(LanceSnapshotCache.create(PROPERTIES, key -> key.table()));
        for (String option : List.of("enabled", "ttl_sec", "refresh_interval_sec", "max_bytes")) {
            var invalid = new java.util.HashMap<>(Map.of(PREFIX + "enabled", "true"));
            invalid.put(PREFIX + option, "0");
            assertThrows(StarRocksConnectorException.class, () -> LanceSnapshotCache.create(invalid, key -> key.table()));
        }
        assertThrows(StarRocksConnectorException.class, () -> LanceSnapshotCache.create(
                Map.of(PREFIX + "enabled", "true", PREFIX + "ttl_sec", "60"), key -> key.table()));
        Map<String, String> restProperties = Map.of(
                "lance.catalog.type", "rest",
                "lance.catalog.warehouse", "/warehouse",
                "lance.rest.uri", "https://namespace.example.org",
                PREFIX + "enabled", "true");
        StarRocksConnectorException cacheError = assertThrows(StarRocksConnectorException.class,
                () -> LanceSnapshotCache.create(restProperties, key -> key.table()));
        assertTrue(cacheError.getMessage().contains("directory"));
        StarRocksConnectorException connectorError = assertThrows(StarRocksConnectorException.class,
                () -> new LanceConnector(new ConnectorContext("lance_rest", "lance", restProperties)));
        assertTrue(connectorError.getMessage().contains("directory"));
    }

    @Test
    void refreshAndExpirationUseTheLastSuccessfulLoad() {
        AtomicLong now = new AtomicLong();
        AtomicInteger version = new AtomicInteger();
        ArrayDeque<Runnable> pending = new ArrayDeque<>();
        var cache = new LanceSnapshotCache(Map.of(), key -> Integer.toString(version.incrementAndGet()),
                now::get, pending::add);
        var key = new LanceSnapshotCache.Key("default", "/warehouse", "data");
        assertEquals("1", cache.get(key));
        now.set(TimeUnit.SECONDS.toNanos(61));
        assertEquals("1", cache.get(key));
        assertEquals("1", cache.get(key));
        while (!pending.isEmpty()) {
            pending.remove().run();
        }
        assertEquals("2", cache.get(key));
        now.set(TimeUnit.SECONDS.toNanos(662));
        assertEquals("3", cache.get(key));
        cache.clear();
        assertEquals("4", cache.get(key));
    }

    @Test
    void manualRefreshReplacesOnlyFutureSnapshots() {
        AtomicInteger version = new AtomicInteger(7);
        LanceDirectoryCatalog directory = new LanceDirectoryCatalog() {
            @Override
            String listTables(String warehouse, String options) {
                return "[\"users\"]";
            }

            @Override
            String describeTable(String warehouse, String options, String table) {
                return "{\"location\":\"/warehouse/users.lance\",\"version\":" + version.get() +
                        ",\"schema\":{\"fields\":[{\"name\":\"id\",\"nullable\":false," +
                        "\"type\":{\"name\":\"int\",\"bitWidth\":32,\"isSigned\":true},\"children\":[]}]}}";
            }
        };
        var loader = new LanceMetadata("test", PROPERTIES, directory);
        var snapshots = new LanceSnapshotCache(Map.of(), loader::loadSnapshot, () -> 0, Runnable::run);
        var first = new LanceMetadata("test", PROPERTIES, directory, snapshots);
        var second = new LanceMetadata("test", PROPERTIES, directory, snapshots);
        var pinned = (LanceTable) first.getTable(null, "default", "USERS");
        version.set(8);
        var cached = (LanceTable) second.getTable(null, "default", "users");
        assertNotSame(pinned, cached);
        assertEquals(7, cached.getDatasetVersion());
        assertThrows(StarRocksConnectorException.class,
                () -> first.refreshTable("default", pinned, List.of("p"), false));
        first.refreshTable("default", pinned, List.of(), false);
        assertSame(pinned, first.getTable(null, "default", "users"));
        assertEquals(7, pinned.getDatasetVersion());
        version.set(0);
        assertThrows(StarRocksConnectorException.class,
                () -> first.refreshTable("default", pinned, List.of(), false));
        var next = new LanceMetadata("test", PROPERTIES, directory, snapshots);
        assertEquals(8, ((LanceTable) next.getTable(null, "default", "users")).getDatasetVersion());
        next.invalidateTableForRead("default", pinned);
        version.set(9);
        assertEquals(9, ((LanceTable) next.getTable(null, "default", "users")).getDatasetVersion());
    }

    @Test
    void isolatesSnapshotsAndInvalidationAcrossNamespaces() throws IOException {
        Path nestedDir = Files.createDirectories(tempWarehouse.resolve("team/project"));
        String root = tempWarehouse.toString();
        String nested = nestedDir.toUri().toASCIIString();
        AtomicInteger rootVersion = new AtomicInteger(1);
        AtomicInteger nestedVersion = new AtomicInteger(10);
        LanceDirectoryCatalog directory = new LanceDirectoryCatalog() {
            @Override
            String listTables(String location, String options) {
                return "[\"users\"]";
            }

            @Override
            String describeTable(String location, String options, String table) {
                boolean isNested = nested.equals(location);
                long ver = isNested ? nestedVersion.get() : rootVersion.get();
                String uri = isNested ? nested + "/users.lance" : root + "/users.lance";
                return "{\"location\":\"" + uri + "\",\"version\":" + ver +
                        ",\"schema\":{\"fields\":[{\"name\":\"id\",\"nullable\":false," +
                        "\"type\":{\"name\":\"int\",\"bitWidth\":32,\"isSigned\":true},\"children\":[]}]}}";
            }
        };
        Map<String, String> props = Map.of("lance.catalog.warehouse", root);
        var loader = new LanceMetadata("test", props, directory);
        var snapshots = new LanceSnapshotCache(Map.of(), loader::loadSnapshot, () -> 0, Runnable::run);

        var q1 = new LanceMetadata("test", props, directory, snapshots);
        var rootTable = (LanceTable) q1.getTable(null, "default", "users");
        var nestedTable = (LanceTable) q1.getTable(null, "team$project", "users");
        assertEquals(1, rootTable.getDatasetVersion());
        assertEquals(10, nestedTable.getDatasetVersion());

        rootVersion.set(2);
        nestedVersion.set(11);
        var q2 = new LanceMetadata("test", props, directory, snapshots);
        assertEquals(1, ((LanceTable) q2.getTable(null, "default", "users")).getDatasetVersion());
        assertEquals(10, ((LanceTable) q2.getTable(null, "team$project", "users")).getDatasetVersion());

        // Refreshing the nested namespace updates only team$project, leaving default cached.
        q2.refreshTable("team$project", nestedTable, List.of(), false);
        var q3 = new LanceMetadata("test", props, directory, snapshots);
        assertEquals(1, ((LanceTable) q3.getTable(null, "default", "users")).getDatasetVersion());
        assertEquals(11, ((LanceTable) q3.getTable(null, "team$project", "users")).getDatasetVersion());

        // Cross-FE invalidation via invalidateCachedTable evicts only the targeted namespace.
        nestedVersion.set(12);
        q3.invalidateCachedTable("TEAM$PROJECT", "USERS");
        var q4 = new LanceMetadata("test", props, directory, snapshots);
        assertEquals(1, ((LanceTable) q4.getTable(null, "default", "users")).getDatasetVersion());
        assertEquals(12, ((LanceTable) q4.getTable(null, "team$project", "users")).getDatasetVersion());
    }
}
