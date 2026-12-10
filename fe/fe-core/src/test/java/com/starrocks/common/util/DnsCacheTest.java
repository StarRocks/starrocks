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

import com.starrocks.common.Config;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.UnknownHostException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;

public class DnsCacheTest {
    private static final String HOST = "cn-0.cn-svc.starrocks.svc.cluster.local";

    private final AtomicLong nanos = new AtomicLong();
    private final AtomicInteger resolveCount = new AtomicInteger();
    private final AtomicInteger runningTasks = new AtomicInteger();
    private final AtomicReference<DnsCache.Resolver> dns = new AtomicReference<>();
    private int savedTtl;

    @BeforeEach
    public void setUp() {
        savedTtl = Config.dns_cache_ttl_seconds;
    }

    @AfterEach
    public void tearDown() {
        Config.dns_cache_ttl_seconds = savedTtl;
        DnsCache.reset();
    }

    private void useCache(Executor resolveExecutor) {
        DnsCache.useResolver(hostname -> {
            resolveCount.incrementAndGet();
            return dns.get().resolve(hostname);
        }, nanos::get, task -> {
            runningTasks.incrementAndGet();
            try {
                resolveExecutor.execute(() -> {
                    try {
                        task.run();
                    } finally {
                        runningTasks.decrementAndGet();
                    }
                });
            } catch (RuntimeException e) {
                runningTasks.decrementAndGet();
                throw e;
            }
        });
    }

    private void passTtl() {
        nanos.addAndGet(TimeUnit.SECONDS.toNanos(Config.dns_cache_ttl_seconds + 1));
    }

    // Also waits for the tasks of the resolve executor to finish: Caffeine completes the lookup before it records
    // the write time of the entry, on the resolve thread, so a test that moves the ticker as soon as the IP shows up
    // may have the entry written at the new time and see no refresh.
    private void waitUntilResolvedTo(String ip) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            if (ip.equals(DnsCache.tryLookup(HOST)) && runningTasks.get() == 0) {
                return;
            }
            Thread.sleep(10);
        }
        Assertions.assertEquals(ip, DnsCache.tryLookup(HOST));
        Assertions.fail("resolve tasks still running");
    }

    @Test
    public void testResolvesOncePerTtl() throws Exception {
        useCache(Runnable::run);
        dns.set(hostname -> "10.0.0.1");

        Assertions.assertEquals("192.168.1.1", DnsCache.tryLookup("192.168.1.1"));
        Assertions.assertEquals(0, resolveCount.get());

        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        Assertions.assertEquals(1, resolveCount.get());

        dns.set(hostname -> "10.0.0.2");
        nanos.addAndGet(TimeUnit.SECONDS.toNanos(Config.dns_cache_ttl_seconds - 1));
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        Assertions.assertEquals(1, resolveCount.get());
        passTtl();
        // the stale read returns the stored address and starts the refresh
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        Assertions.assertEquals("10.0.0.2", DnsCache.tryLookup(HOST));
        Assertions.assertEquals("10.0.0.2", DnsCache.tryLookup(HOST));
        Assertions.assertEquals(2, resolveCount.get());
    }

    // A follower that replays a node coming back starts the refresh due for an entry older than the TTL, so the first
    // request that uses the node gets the new address. A younger entry is left as is, and so is a hostname under a
    // zero TTL, where a lookup would wait on DNS.
    @Test
    public void testRefreshIfDue() {
        useCache(Runnable::run);
        dns.set(hostname -> "10.0.0.1");
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));

        dns.set(hostname -> "10.0.0.2");
        DnsCache.refreshIfDue(HOST);
        Assertions.assertEquals(1, resolveCount.get());
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        passTtl();
        DnsCache.refreshIfDue(HOST);
        Assertions.assertEquals(2, resolveCount.get());
        Assertions.assertEquals("10.0.0.2", DnsCache.tryLookup(HOST));

        // a hostname not looked up yet gets its first lookup
        DnsCache.refreshIfDue("cn-1.cn-svc.starrocks.svc.cluster.local");
        Assertions.assertEquals(3, resolveCount.get());
        Assertions.assertEquals("10.0.0.2", DnsCache.tryLookup("cn-1.cn-svc.starrocks.svc.cluster.local"));

        DnsCache.refreshIfDue("10.0.0.9");
        Assertions.assertEquals(3, resolveCount.get());
        // a zero TTL bypasses the cache, so nothing is looked up for it
        Config.dns_cache_ttl_seconds = 0;
        DnsCache.refreshIfDue("cn-2.cn-svc.starrocks.svc.cluster.local");
        Assertions.assertEquals(3, resolveCount.get());
    }

    // A lookup made while holding a table lock must not wait on DNS once the hostname has been resolved:
    // with the resolver hung, it returns the last resolved address and re-resolves in the background.
    @Test
    public void testStaleAddressIsReturnedWithoutWaitingForDns() throws Exception {
        ExecutorService resolveExecutor = Executors.newSingleThreadExecutor();
        try {
            useCache(resolveExecutor);
            dns.set(hostname -> "10.0.0.1");
            DnsCache.tryLookup(HOST);
            waitUntilResolvedTo("10.0.0.1");

            CountDownLatch dnsRecovers = new CountDownLatch(1);
            CountDownLatch refreshStarted = new CountDownLatch(1);
            dns.set(hostname -> {
                refreshStarted.countDown();
                try {
                    dnsRecovers.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return "10.0.0.2";
            });
            passTtl();
            for (int i = 0; i < 3; i++) {
                String ip = Assertions.assertTimeoutPreemptively(Duration.ofSeconds(1), () -> DnsCache.tryLookup(HOST));
                Assertions.assertEquals("10.0.0.1", ip);
            }
            Assertions.assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));

            dnsRecovers.countDown();
            waitUntilResolvedTo("10.0.0.2");
            Assertions.assertEquals(2, resolveCount.get());
        } finally {
            resolveExecutor.shutdownNow();
        }
    }

    // A hostname that has never been resolved, e.g. a node added a moment ago, must not make a lookup that holds a
    // table lock wait on DNS either: it gets the hostname back while one lookup runs in the background.
    @Test
    public void testFirstLookupDoesNotWaitForDns() throws Exception {
        ExecutorService resolveExecutor = Executors.newSingleThreadExecutor();
        try {
            useCache(resolveExecutor);
            CountDownLatch dnsRecovers = new CountDownLatch(1);
            CountDownLatch lookupStarted = new CountDownLatch(1);
            dns.set(hostname -> {
                lookupStarted.countDown();
                try {
                    dnsRecovers.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return "10.0.0.1";
            });
            for (int i = 0; i < 3; i++) {
                String ip = Assertions.assertTimeoutPreemptively(Duration.ofSeconds(1), () -> DnsCache.tryLookup(HOST));
                Assertions.assertEquals(HOST, ip);
            }
            Assertions.assertTrue(lookupStarted.await(5, TimeUnit.SECONDS));

            dnsRecovers.countDown();
            waitUntilResolvedTo("10.0.0.1");
            // the three lookups shared one resolution
            Assertions.assertEquals(1, resolveCount.get());
        } finally {
            resolveExecutor.shutdownNow();
        }
    }

    @Test
    public void testFailedRefreshKeepsLastResolvedAddress() throws Exception {
        useCache(Runnable::run);
        dns.set(hostname -> "10.0.0.1");
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));

        dns.set(hostname -> {
            throw new UnknownHostException(hostname);
        });
        for (int i = 0; i < 3; i++) {
            passTtl();
            Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
            Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        }
        // one failed re-resolution per TTL, not one per lookup
        Assertions.assertEquals(4, resolveCount.get());
    }

    // A node that restarted may have a new IP: once its hostname is invalidated, the next lookup resolves it again
    // instead of using the old IP until the TTL passes.
    @Test
    public void testInvalidateResolvesAgainOnNextLookup() throws Exception {
        useCache(Runnable::run);
        dns.set(hostname -> "10.0.0.1");
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));

        dns.set(hostname -> "10.0.0.2");
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        DnsCache.invalidate(HOST);
        Assertions.assertEquals("10.0.0.2", DnsCache.tryLookup(HOST));
        Assertions.assertEquals("10.0.0.2", DnsCache.tryLookup(HOST));
        Assertions.assertEquals(2, resolveCount.get());
    }

    // When the lookup made by invalidate fails, the hostname itself is returned, as for a hostname not resolved yet,
    // until the regular refresh resolves it one TTL later.
    @Test
    public void testFailedInvalidateLookupReturnsHostnameUntilRefresh() {
        useCache(Runnable::run);
        dns.set(hostname -> "10.0.0.1");
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));

        dns.set(hostname -> {
            throw new UnknownHostException(hostname);
        });
        DnsCache.invalidate(HOST);
        Assertions.assertEquals(HOST, DnsCache.tryLookup(HOST));
        // the refresh fails as well and keeps the hostname
        passTtl();
        Assertions.assertEquals(HOST, DnsCache.tryLookup(HOST));
        Assertions.assertEquals(HOST, DnsCache.tryLookup(HOST));

        dns.set(hostname -> "10.0.0.2");
        Assertions.assertEquals(HOST, DnsCache.tryLookup(HOST));
        Assertions.assertEquals(3, resolveCount.get());
        passTtl();
        // the stale read returns the hostname and starts the refresh
        Assertions.assertEquals(HOST, DnsCache.tryLookup(HOST));
        Assertions.assertEquals("10.0.0.2", DnsCache.tryLookup(HOST));
        Assertions.assertEquals(4, resolveCount.get());
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // A re-resolution that started before the hostname was invalidated, e.g. one that hung and then failed and so
    // returns the old IP, must not put the old IP back.
    @Test
    public void testInvalidateDropsRefreshInFlight() throws Exception {
        ExecutorService resolveExecutor = Executors.newSingleThreadExecutor();
        try {
            useCache(resolveExecutor);
            dns.set(hostname -> "10.0.0.1");
            DnsCache.tryLookup(HOST);
            waitUntilResolvedTo("10.0.0.1");

            CountDownLatch refreshStarted = new CountDownLatch(1);
            CountDownLatch refreshMayFinish = new CountDownLatch(1);
            dns.set(hostname -> {
                refreshStarted.countDown();
                await(refreshMayFinish);
                throw new UnknownHostException(hostname);
            });
            passTtl();
            Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
            Assertions.assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));

            dns.set(hostname -> "10.0.0.2");
            DnsCache.invalidate(HOST);
            refreshMayFinish.countDown();
            // the refresh, its completion and the new lookup run in turn on the single resolve thread
            resolveExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);

            Assertions.assertEquals("10.0.0.2", DnsCache.tryLookup(HOST));
            Assertions.assertEquals(3, resolveCount.get());
        } finally {
            resolveExecutor.shutdownNow();
        }
    }

    // The same, in the other order: the lookup made by invalidate fails first, and the re-resolution that started
    // before finishes afterwards with the old IP, either because it failed too or because DNS still gave the old IP.
    // An entry left empty by the failed lookup would take the old IP for another TTL.
    @Test
    public void testRefreshFinishingAfterFailedInvalidateLookupIsDropped() throws Exception {
        checkRefreshFinishingAfterFailedInvalidateLookup(false);
        checkRefreshFinishingAfterFailedInvalidateLookup(true);
    }

    private void checkRefreshFinishingAfterFailedInvalidateLookup(boolean refreshResolves) throws Exception {
        ExecutorService resolveExecutor = Executors.newFixedThreadPool(2);
        try {
            useCache(resolveExecutor);
            dns.set(hostname -> "10.0.0.1");
            DnsCache.tryLookup(HOST);
            waitUntilResolvedTo("10.0.0.1");

            CountDownLatch refreshStarted = new CountDownLatch(1);
            CountDownLatch refreshMayFinish = new CountDownLatch(1);
            dns.set(hostname -> {
                refreshStarted.countDown();
                await(refreshMayFinish);
                if (refreshResolves) {
                    return "10.0.0.1";
                }
                throw new UnknownHostException(hostname);
            });
            passTtl();
            Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
            Assertions.assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));

            dns.set(hostname -> {
                throw new UnknownHostException(hostname);
            });
            DnsCache.invalidate(HOST);
            // the failed lookup runs on the other resolve thread, which then runs this task
            resolveExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            refreshMayFinish.countDown();
            resolveExecutor.shutdown();
            Assertions.assertTrue(resolveExecutor.awaitTermination(5, TimeUnit.SECONDS));

            Assertions.assertEquals(HOST, DnsCache.tryLookup(HOST), "refresh resolves: " + refreshResolves);
        } finally {
            resolveExecutor.shutdownNow();
        }
    }

    // Hostnames looked up once, e.g. ones taken from requests, must not grow the cache without bound, nor push out
    // the hostname of a node that is looked up all the time.
    @Test
    public void testCacheIsBounded() {
        useCache(Runnable::run);
        dns.set(hostname -> "10.0.0.1");
        for (int i = 0; i < 20; i++) {
            DnsCache.tryLookup(HOST);
        }
        for (int i = 0; i < DnsCache.MAX_HOSTNAMES + 1000; i++) {
            DnsCache.tryLookup("host-" + i + ".example.com");
            if (i % 100 == 0) {
                DnsCache.tryLookup(HOST);
            }
        }
        Assertions.assertTrue(DnsCache.size() <= DnsCache.MAX_HOSTNAMES, "size: " + DnsCache.size());
        int resolved = resolveCount.get();
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        Assertions.assertEquals(resolved, resolveCount.get());
    }

    @Test
    public void testNeverResolvedHostnameIsReturnedAsIs() {
        useCache(Runnable::run);
        dns.set(hostname -> {
            throw new UnknownHostException(hostname);
        });
        Assertions.assertEquals(HOST, DnsCache.tryLookup(HOST));

        // a failed first lookup is not kept, so the next lookup resolves again
        dns.set(hostname -> "10.0.0.1");
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
    }

    // A hostname that does not resolve, e.g. that of a registered node whose DNS record is gone, is looked up by
    // every request. Its failures must not each log a warning with a stack trace.
    @Test
    public void testFailedFirstLookupsDoNotLog() {
        List<LogRecord> warnings = new CopyOnWriteArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                    warnings.add(record);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        java.util.logging.Logger caffeineLogger = java.util.logging.Logger.getLogger("com.github.benmanes.caffeine");
        caffeineLogger.addHandler(handler);
        try {
            useCache(Runnable::run);
            dns.set(hostname -> {
                throw new UnknownHostException(hostname);
            });
            for (int i = 0; i < 100; i++) {
                Assertions.assertEquals(HOST, DnsCache.tryLookup(HOST));
            }
            // each lookup tries again: nothing is stored for a failed first lookup
            Assertions.assertEquals(100, resolveCount.get());
            Assertions.assertTrue(warnings.isEmpty(), "Caffeine logged: " + warnings.size());
        } finally {
            caffeineLogger.removeHandler(handler);
        }
    }

    // dns_cache_ttl_seconds = 0 is documented as disabling the DNS cache, so every lookup resolves.
    @Test
    public void testZeroTtlResolvesOnEveryLookup() throws Exception {
        Config.dns_cache_ttl_seconds = 0;
        useCache(Runnable::run);
        dns.set(hostname -> "10.0.0.1");
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        Assertions.assertEquals(2, resolveCount.get());

        dns.set(hostname -> {
            throw new UnknownHostException(hostname);
        });
        Assertions.assertEquals(HOST, DnsCache.tryLookup(HOST));
    }

    // A negative dns_cache_ttl_seconds caches forever, as it does for the JVM DNS cache, so invalidate does not
    // resolve again either: the JVM would return the same IP.
    @Test
    public void testNegativeTtlNeverReResolves() throws Exception {
        Config.dns_cache_ttl_seconds = -1;
        useCache(Runnable::run);
        dns.set(hostname -> "10.0.0.1");
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));

        dns.set(hostname -> "10.0.0.2");
        nanos.addAndGet(TimeUnit.MINUTES.toNanos(30));
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        DnsCache.invalidate(HOST);
        Assertions.assertEquals("10.0.0.1", DnsCache.tryLookup(HOST));
        Assertions.assertEquals(1, resolveCount.get());
    }
}
