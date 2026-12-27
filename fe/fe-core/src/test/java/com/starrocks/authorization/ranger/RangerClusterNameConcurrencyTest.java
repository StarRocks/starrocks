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
package com.starrocks.authorization.ranger;

import com.starrocks.authorization.PrivilegeType;
import com.starrocks.authorization.ranger.starrocks.RangerStarRocksAccessController;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.qe.ConnectContext;
import com.starrocks.type.IntegerType;
import mockit.Mock;
import mockit.MockUp;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.policyengine.RangerAccessResultProcessor;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Many sessions with different cluster names checked at the same time by one controller. Each worker thread's
 * thread-local ConnectContext belongs to another session, as when NIO worker threads are reused, so a request
 * that took its cluster name from the thread-local instead of the checked session would be caught.
 */
public class RangerClusterNameConcurrencyTest {
    private static final int SESSIONS = 32;
    private static final int CHECKS = 4000;

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    private static String expectedName(int i) {
        // every fourth session is not pinned and must carry the default name
        return i % 4 == 0 ? RangerStarRocksAccessRequest.DEFAULT_CLUSTER_NAME : "pin-" + i;
    }

    private static void record(Map<String, ConcurrentLinkedQueue<String>> sent, RangerAccessRequest request) {
        sent.computeIfAbsent(request.getUser(), k -> new ConcurrentLinkedQueue<>()).add(request.getClusterName());
    }

    @Test
    public void testConcurrentSessionsEachSendTheirOwnClusterName() throws Exception {
        // user name -> cluster names that requests for that user carried
        Map<String, ConcurrentLinkedQueue<String>> sent = new ConcurrentHashMap<>();
        new MockUp<RangerBasePlugin>() {
            @Mock
            RangerAccessResult isAccessAllowed(RangerAccessRequest request) {
                record(sent, request);
                RangerAccessResult result = new RangerAccessResult(1, "starrocks",
                        new RangerServiceDef(), new RangerAccessRequestImpl());
                result.setIsAllowed(true);
                return result;
            }

            @Mock
            RangerAccessResult evalDataMaskPolicies(RangerAccessRequest request,
                                                    RangerAccessResultProcessor resultProcessor) {
                record(sent, request);
                return null;
            }

            @Mock
            RangerAccessResult evalRowFilterPolicies(RangerAccessRequest request,
                                                     RangerAccessResultProcessor resultProcessor) {
                record(sent, request);
                return null;
            }
        };

        List<ConnectContext> sessions = new ArrayList<>();
        for (int i = 0; i < SESSIONS; i++) {
            ConnectContext ctx = new ConnectContext();
            ctx.setCurrentUserIdentity(new UserIdentity("u" + i, "%"));
            if (i % 4 != 0) {
                ctx.getSessionVariable().setRangerAccessClusterName("pin-" + i);
            }
            sessions.add(ctx);
        }
        RangerStarRocksAccessController controller = new RangerStarRocksAccessController();
        RangerAccessResourceImpl resource = new RangerAccessResourceImpl();
        Column column = new Column("c1", IntegerType.INT);

        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch start = new CountDownLatch(1);
        Random random = new Random(86846);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int k = 0; k < CHECKS; k++) {
                final int i = random.nextInt(SESSIONS);
                // the thread-local is some other session, pinned or not, chosen at random
                final int other = (i + 1 + random.nextInt(SESSIONS - 1)) % SESSIONS;
                futures.add(pool.submit(() -> {
                    start.await();
                    sessions.get(other).setThreadLocalInfo();
                    try {
                        ConnectContext checked = sessions.get(i);
                        controller.checkSystemAction(checked, PrivilegeType.OPERATE);
                        controller.getColumnMaskingExpression(resource, column, checked);
                        controller.getColumnMaskingExpressionWithoutAudit(resource, column, checked);
                        controller.getRowAccessExpression(resource, checked);
                        controller.getRowAccessExpressionWithoutAudit(resource, checked);
                    } finally {
                        ConnectContext.remove();
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get(60, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
            Assertions.assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        }

        int total = 0;
        for (int i = 0; i < SESSIONS; i++) {
            ConcurrentLinkedQueue<String> names = sent.get("u" + i);
            if (names == null) {
                continue;
            }
            for (String name : names) {
                Assertions.assertEquals(expectedName(i), name, "session " + i + " sent another session's name");
            }
            total += names.size();
        }
        // one permission check, two masking and two row-filter requests per task
        Assertions.assertEquals(CHECKS * 5, total);
    }
}
