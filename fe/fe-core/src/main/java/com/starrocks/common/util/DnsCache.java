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

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import com.google.common.annotations.VisibleForTesting;
import com.starrocks.common.Config;
import com.starrocks.common.ThreadPoolManager;
import org.apache.commons.validator.routines.InetAddressValidator;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

// Translates a hostname to an IP. Callers such as load planning resolve every node while holding a table
// lock, so tryLookup never waits on DNS: each hostname keeps its last resolved IP, which is returned right
// away and re-resolved in the background after dns_cache_ttl_seconds. A failed re-resolution keeps the last
// resolved IP instead of falling back to the hostname. NodeAddressRefresher keeps the hostnames of all alive
// nodes resolved, so a request rarely finds a hostname that has not been resolved yet.
//
// dns_cache_ttl_seconds = 0 bypasses this cache and resolves on every call, as documented for that value.
public class DnsCache {
    private static final Logger LOG = LogManager.getLogger(DnsCache.class);

    // Drop hostnames that are no longer looked up, e.g. those of removed nodes, or of nodes that stay down and
    // that no request uses. NodeAddressRefresher looks up every alive node several times within this window,
    // whatever the TTL, so their hostnames never expire.
    public static final long EXPIRE_AFTER_ACCESS_SECONDS = TimeUnit.HOURS.toSeconds(1);

    // Bounds the memory held by hostnames, far above the number of nodes in a cluster. Hostnames looked up often
    // are the last to be evicted.
    @VisibleForTesting
    static final long MAX_HOSTNAMES = 10_000;

    private static final int RESOLVE_THREADS = 8;

    @FunctionalInterface
    interface Resolver {
        String resolve(String hostname) throws UnknownHostException;
    }

    private static final Resolver SYSTEM_RESOLVER = hostname -> InetAddress.getByName(hostname).getHostAddress();

    // Lookups run here, not on the common ForkJoinPool, since a hung DNS lookup blocks its thread until the
    // resolver times out. Caffeine runs at most one lookup per hostname at a time, and invalidate adds one only
    // when a node restarts or its host changes, so the unbounded queue stays short: it never rejects a task and
    // never blocks the caller. While some hostnames hang, the others wait in the queue and keep serving their
    // last resolved IP.
    private static final Executor RESOLVE_EXECUTOR = newResolveExecutor();

    private static volatile Resolver resolver = SYSTEM_RESOLVER;
    private static volatile Executor executor = RESOLVE_EXECUTOR;
    private static volatile AsyncLoadingCache<String, String> cache =
            newCache(SYSTEM_RESOLVER, Ticker.systemTicker(), RESOLVE_EXECUTOR);

    private static Executor newResolveExecutor() {
        ThreadPoolExecutor executor = ThreadPoolManager.newDaemonThreadPool(RESOLVE_THREADS, RESOLVE_THREADS,
                60, TimeUnit.SECONDS, new LinkedBlockingQueue<>(), new ThreadPoolExecutor.AbortPolicy(),
                "dns-cache-resolve", false);
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    @VisibleForTesting
    static void useResolver(Resolver newResolver, Ticker ticker, Executor newExecutor) {
        resolver = newResolver;
        executor = newExecutor;
        cache = newCache(newResolver, ticker, newExecutor);
    }

    @VisibleForTesting
    static long size() {
        cache.synchronous().cleanUp();
        return cache.synchronous().estimatedSize();
    }

    @VisibleForTesting
    static void reset() {
        useResolver(SYSTEM_RESOLVER, Ticker.systemTicker(), RESOLVE_EXECUTOR);
    }

    private static AsyncLoadingCache<String, String> newCache(Resolver dns, Ticker ticker, Executor executor) {
        Caffeine<Object, Object> builder = Caffeine.newBuilder()
                .ticker(ticker)
                .executor(executor)
                .maximumSize(MAX_HOSTNAMES)
                .expireAfterAccess(EXPIRE_AFTER_ACCESS_SECONDS, TimeUnit.SECONDS);
        // A negative TTL caches forever, as it does for the JVM DNS cache. A zero TTL never reaches the cache.
        if (Config.dns_cache_ttl_seconds > 0) {
            builder.refreshAfterWrite(Config.dns_cache_ttl_seconds, TimeUnit.SECONDS);
        }
        return builder.buildAsync(new CacheLoader<String, String>() {
            // A hostname that does not resolve, e.g. that of a registered node whose DNS record is gone, is looked
            // up again by every request. Return null rather than throw: Caffeine then stores nothing and, unlike
            // for an exception, logs nothing, so the failures do not each log a stack trace. The next lookup tries
            // again, which the JVM keeps cheap by caching the failure for networkaddress.cache.negative.ttl.
            @Override
            public String load(String hostname) {
                return resolveOrNull(dns, hostname);
            }

            // A failed refresh returns the old value instead of failing, so Caffeine does not log it: log it here.
            // Returning the old value keeps it until the next refresh, one TTL later. After a lookup by invalidate
            // failed, that value is the hostname itself.
            @Override
            public String reload(String hostname, String oldIp) {
                try {
                    return dns.resolve(hostname);
                } catch (UnknownHostException e) {
                    if (oldIp.equals(hostname)) {
                        LOG.warn("failed to resolve {}", hostname);
                    } else {
                        LOG.warn("failed to resolve {}, keep using its last resolved address {}", hostname, oldIp);
                    }
                    return oldIp;
                }
            }
        });
    }

    private static String resolveOrNull(Resolver dns, String hostname) {
        try {
            return dns.resolve(hostname);
        } catch (UnknownHostException e) {
            return null;
        }
    }

    // Forgets the last resolved IP of the hostname, e.g. when its node restarted and may have a new IP, and
    // resolves it again in the background, so lookups do not use the old IP for up to one more TTL. Until that
    // lookup completes, tryLookup returns the hostname, as for a hostname not resolved yet.
    //
    // The entry is replaced by the new lookup and never left empty. Caffeine discards the result of a
    // re-resolution that was already running, which may be the old IP, once the entry has been replaced, but it
    // stores that result in an empty entry. A lookup that completes with nothing empties the entry, so a failed
    // lookup completes with the hostname itself instead: tryLookup returns it as is, and the regular refresh
    // resolves the hostname again one TTL later.
    //
    // With a negative TTL, the JVM keeps every resolved address until the FE restarts, so resolving again would
    // return the same IP.
    public static void invalidate(String hostname) {
        if (InetAddressValidator.getInstance().isValid(hostname) || Config.dns_cache_ttl_seconds <= 0) {
            return;
        }
        Resolver dns = resolver;
        cache.put(hostname, CompletableFuture.supplyAsync(() -> {
            String ip = resolveOrNull(dns, hostname);
            return ip != null ? ip : hostname;
        }, executor));
    }

    // Starts, in the background, the re-resolution of the hostname if its stored IP is older than the TTL, or its
    // first lookup if it has none, so that the next lookup gets the result instead of the old IP. A younger entry
    // is left as is. Unlike tryLookup, it never waits on DNS, also with dns_cache_ttl_seconds = 0, where tryLookup
    // resolves on the caller's thread: that TTL bypasses the cache, so it does nothing.
    public static void refreshIfDue(String hostname) {
        if (InetAddressValidator.getInstance().isValid(hostname) || Config.dns_cache_ttl_seconds == 0) {
            return;
        }
        cache.get(hostname);
    }

    // Returns the IP of the hostname without waiting on DNS. If the hostname has not been resolved yet, or its
    // first lookup or the one made by invalidate failed, returns the hostname itself, and the IP once a later
    // lookup in the background resolves it.
    public static String tryLookup(String hostname) {
        if (InetAddressValidator.getInstance().isValid(hostname)) {
            return hostname;
        }
        if (Config.dns_cache_ttl_seconds == 0) {
            try {
                return resolver.resolve(hostname);
            } catch (UnknownHostException e) {
                return hostname;
            }
        }
        try {
            String ip = cache.get(hostname).getNow(hostname);
            // null: the first lookup failed
            return ip != null ? ip : hostname;
        } catch (CompletionException | CancellationException e) {
            return hostname;
        }
    }
}
