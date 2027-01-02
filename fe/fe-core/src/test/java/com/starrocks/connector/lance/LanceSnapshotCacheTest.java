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
import com.starrocks.connector.exception.StarRocksConnectorException;
import org.junit.jupiter.api.Test;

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

class LanceSnapshotCacheTest {
    private static final Map<String, String> PROPERTIES = Map.of("lance.catalog.warehouse", "/warehouse");

    @Test
    void validatesOptInAndBounds() {
        assertNull(LanceSnapshotCache.create(PROPERTIES, name -> name));
        for (String option : List.of("enabled", "ttl_sec", "refresh_interval_sec", "max_bytes")) {
            var invalid = new java.util.HashMap<>(Map.of(PREFIX + "enabled", "true"));
            invalid.put(PREFIX + option, "0");
            assertThrows(StarRocksConnectorException.class, () -> LanceSnapshotCache.create(invalid, name -> name));
        }
        assertThrows(StarRocksConnectorException.class, () -> LanceSnapshotCache.create(
                Map.of(PREFIX + "enabled", "true", PREFIX + "ttl_sec", "60"), name -> name));
    }

    @Test
    void refreshAndExpirationUseTheLastSuccessfulLoad() {
        AtomicLong now = new AtomicLong();
        AtomicInteger version = new AtomicInteger();
        ArrayDeque<Runnable> pending = new ArrayDeque<>();
        var cache = new LanceSnapshotCache(Map.of(), key -> Integer.toString(version.incrementAndGet()),
                now::get, pending::add);
        assertEquals("1", cache.get("data"));
        now.set(TimeUnit.SECONDS.toNanos(61));
        assertEquals("1", cache.get("data"));
        assertEquals("1", cache.get("data"));
        while (!pending.isEmpty()) {
            pending.remove().run();
        }
        assertEquals("2", cache.get("data"));
        now.set(TimeUnit.SECONDS.toNanos(662));
        assertEquals("3", cache.get("data"));
        cache.clear();
        assertEquals("4", cache.get("data"));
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
}
