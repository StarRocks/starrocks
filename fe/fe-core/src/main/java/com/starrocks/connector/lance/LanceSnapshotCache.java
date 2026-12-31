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

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.Ticker;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.exception.StarRocksConnectorException;

import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/** One directory catalog generation owns the loader and immutable metadata, never SDK handles or query tables. */
final class LanceSnapshotCache {
    static final String PREFIX = "lance.fe.snapshot_cache.";

    record Key(String database, String location, String table) {
    }

    private final LoadingCache<Key, String> snapshots;
    private final Function<Key, String> loader;

    private static class RefreshPool {
        static final Executor EXECUTOR = ThreadPoolManager.newDaemonFixedThreadPoolWithAbortPolicy(
                2, 128, "lance-snapshot-refresh", true);
    }

    static LanceSnapshotCache create(Map<String, String> properties, Function<Key, String> loader) {
        String enabled = properties.getOrDefault(PREFIX + "enabled", "false").trim();
        if ("false".equalsIgnoreCase(enabled)) {
            return null;
        }
        if (!"true".equalsIgnoreCase(enabled)) {
            throw new StarRocksConnectorException(PREFIX + "enabled must be true or false");
        }
        if ("rest".equalsIgnoreCase(properties.getOrDefault("lance.catalog.type", "directory"))) {
            throw new StarRocksConnectorException(PREFIX + "enabled is supported only for directory catalogs");
        }
        return new LanceSnapshotCache(properties, loader, Ticker.systemTicker(), RefreshPool.EXECUTOR);
    }

    LanceSnapshotCache(Map<String, String> properties, Function<Key, String> loader, Ticker ticker, Executor executor) {
        long refresh = positive(properties, "refresh_interval_sec", 60);
        long ttl = positive(properties, "ttl_sec", 600);
        if (refresh >= ttl) {
            throw new StarRocksConnectorException(PREFIX + "ttl_sec must exceed the refresh interval");
        }
        this.loader = loader;
        snapshots = Caffeine.newBuilder()
                .ticker(ticker)
                .executor(executor)
                .maximumWeight(positive(properties, "max_bytes", 268435456))
                .weigher((Key key, String json) -> (int) Math.min(Integer.MAX_VALUE,
                        128L + 2L * (key.database().length() + key.location().length() + key.table().length())
                                + 2L * json.length()))
                .expireAfterWrite(ttl, TimeUnit.SECONDS)
                .refreshAfterWrite(refresh, TimeUnit.SECONDS)
                .build(loader::apply);
    }

    private static long positive(Map<String, String> properties, String suffix, int defaultValue) {
        try {
            int value = Integer.parseInt(properties.getOrDefault(PREFIX + suffix, Integer.toString(defaultValue)).trim());
            if (value > 0) {
                return value;
            }
        } catch (NumberFormatException ignored) {
            // Keep untrusted property values out of diagnostics.
        }
        throw new StarRocksConnectorException(PREFIX + suffix + " must be a positive integer");
    }

    String get(Key key) {
        String hit = snapshots.getIfPresent(key);
        Tracers.count(Tracers.Module.EXTERNAL, hit == null ? "Lance.snapshotCacheMiss" : "Lance.snapshotCacheHit", 1);
        return hit == null ? snapshots.get(key) : hit;
    }

    void refresh(Key key) {
        // A manual refresh replaces the entry atomically. A failed load preserves the prior TTL.
        snapshots.asMap().compute(key, (k, prior) -> loader.apply(k));
    }

    void invalidate(String database, String table) {
        snapshots.asMap().keySet().removeIf(key -> key.database().equalsIgnoreCase(database)
                && key.table().equalsIgnoreCase(table));
    }

    void clear() {
        snapshots.invalidateAll();
    }
}
