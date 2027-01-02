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
    private final LoadingCache<String, String> snapshots;
    private final Function<String, String> loader;

    private static class RefreshPool {
        static final Executor EXECUTOR = ThreadPoolManager.newDaemonFixedThreadPoolWithAbortPolicy(
                2, 128, "lance-snapshot-refresh", true);
    }

    static LanceSnapshotCache create(Map<String, String> properties, Function<String, String> loader) {
        String enabled = properties.getOrDefault(PREFIX + "enabled", "false").trim();
        if ("false".equalsIgnoreCase(enabled)) {
            return null;
        }
        if (!"true".equalsIgnoreCase(enabled)) {
            throw new StarRocksConnectorException(PREFIX + "enabled must be true or false");
        }
        return new LanceSnapshotCache(properties, loader, Ticker.systemTicker(), RefreshPool.EXECUTOR);
    }

    LanceSnapshotCache(Map<String, String> properties, Function<String, String> loader, Ticker ticker, Executor executor) {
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
                .weigher((String key, String json) -> (int) Math.min(Integer.MAX_VALUE,
                        128L + 2L * key.length() + 2L * json.length()))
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

    String get(String name) {
        String hit = snapshots.getIfPresent(name);
        Tracers.count(Tracers.Module.EXTERNAL, hit == null ? "Lance.snapshotCacheMiss" : "Lance.snapshotCacheHit", 1);
        return hit == null ? snapshots.get(name) : hit;
    }

    void refresh(String name) {
        // A manual refresh replaces the entry atomically. A failed load preserves the prior TTL.
        snapshots.asMap().compute(name, (key, prior) -> loader.apply(key));
    }

    void invalidate(String name) {
        snapshots.asMap().keySet().removeIf(key -> key.equalsIgnoreCase(name));
    }

    void clear() {
        snapshots.invalidateAll();
    }
}
