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

package com.starrocks.listener;

import com.google.common.collect.Sets;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.Table;
import com.starrocks.common.MaterializedViewExceptions;
<<<<<<< HEAD
=======
import com.starrocks.common.RefreshFailureKind;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.persist.gson.GsonUtils;
>>>>>>> 696565f2600... [BugFix][RB-2462] Keep a restored table's related-MV set concurrent so load triggers don't drop MVs (#73199)
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.LocalMetastore;
import com.starrocks.sql.ast.PartitionRangeDesc;
import com.starrocks.sql.common.PListCell;
import com.starrocks.sql.optimizer.rule.transformation.materialization.MVTestBase;
import com.starrocks.sql.util.EitherOr;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

<<<<<<< HEAD
import java.util.Collections;
=======
import java.util.Iterator;
import java.util.LinkedHashSet;
>>>>>>> 696565f2600... [BugFix][RB-2462] Keep a restored table's related-MV set concurrent so load triggers don't drop MVs (#73199)
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

public class LoadJobMVListenerTest extends MVTestBase {

    private static Database getDb() {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
    }

    private static Table getBaseTable(String tableName) {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(DB_NAME, tableName);
    }

    private AtomicInteger mockRefreshCallCount() {
        AtomicInteger callCount = new AtomicInteger(0);
        new MockUp<LocalMetastore>() {
            @Mock
            public String refreshMaterializedView(String dbName, String mvName, boolean force,
                                                   EitherOr<PartitionRangeDesc, Set<PListCell>> partitionDesc,
                                                   int priority, boolean mergeRedundant, boolean isManual) {
                callCount.incrementAndGet();
                return null;
            }
        };
        return callCount;
    }

    @Test
    public void testSkipsAutoTriggerWhenMvSuspendedByConsecutiveFailures() throws Exception {
        starRocksAssert.withTable("CREATE TABLE lt_base_t1 (\n" +
                "   k1 int,\n" +
                "   k2 date,\n" +
                "   k3 string\n" +
                ")\n" +
                "DUPLICATE KEY(k1);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv1\n" +
                "REFRESH ON_CHANGE\n" +
                "AS select sum(k1), k2, k3 from lt_base_t1 group by k2, k3;");
        MaterializedView mv = getMv("lt_mv1");
        mv.setInactiveAndReason(MaterializedViewExceptions.inactiveReasonForConsecutiveFailures(mv.getName()));

        AtomicInteger callCount = mockRefreshCallCount();
        LoadJobMVListener.INSTANCE.onTableDataChange(getDb(), getBaseTable("lt_base_t1"));

        Assertions.assertEquals(0, callCount.get(),
                "auto-trigger must not resubmit a refresh for an MV suspended by consecutive failures");
    }

    @Test
    public void testSkipsAutoTriggerWhenMvSchemaNoLongerMatches() throws Exception {
        starRocksAssert.withTable("CREATE TABLE lt_base_t4 (\n" +
                "   k1 int,\n" +
                "   k2 date,\n" +
                "   k3 string\n" +
                ")\n" +
                "DUPLICATE KEY(k1);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv4\n" +
                "REFRESH ASYNC\n" +
                "AS select sum(k1), k2, k3 from lt_base_t4 group by k2, k3;");
        MaterializedView mv = getMv("lt_mv4");
        // Not the constant: going through the producer keeps the marker -> reason -> blocked-set chain covered.
        mv.setInactiveAndReason(MaterializedViewExceptions.inactiveReasonForBreakingFailure(
                new RuntimeException(MaterializedViewExceptions.inactiveReasonForColumnChanged(
                        Collections.singleton("column count 6 vs 7"))), mv.getName()));

        AtomicInteger callCount = mockRefreshCallCount();
        LoadJobMVListener.INSTANCE.onTableDataChange(getDb(), getBaseTable("lt_base_t4"));

        Assertions.assertEquals(0, callCount.get(),
                "auto-trigger must not resubmit a refresh for an MV whose stored schema no longer matches");
    }

    @Test
    public void testStillTriggersForTransientlyInactiveMv() throws Exception {
        starRocksAssert.withTable("CREATE TABLE lt_base_t2 (\n" +
                "   k1 int,\n" +
                "   k2 date,\n" +
                "   k3 string\n" +
                ")\n" +
                "DUPLICATE KEY(k1);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv2\n" +
                "REFRESH ON_CHANGE\n" +
                "AS select sum(k1), k2, k3 from lt_base_t2 group by k2, k3;");
        MaterializedView mv = getMv("lt_mv2");
        // A reason that is NOT in MVActiveChecker's non-auto-activatable set -- retry should still
        // be attempted so a transient breakage keeps self-healing on the next write.
        mv.setInactiveAndReason("some transient error unrelated to the blocked reasons");

        AtomicInteger callCount = mockRefreshCallCount();
        LoadJobMVListener.INSTANCE.onTableDataChange(getDb(), getBaseTable("lt_base_t2"));

        Assertions.assertEquals(1, callCount.get(),
                "auto-trigger must still retry an MV that is inactive for a self-healing reason");
    }

    @Test
    public void testStillTriggersForActiveMv() throws Exception {
        starRocksAssert.withTable("CREATE TABLE lt_base_t3 (\n" +
                "   k1 int,\n" +
                "   k2 date,\n" +
                "   k3 string\n" +
                ")\n" +
                "DUPLICATE KEY(k1);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv3\n" +
                "REFRESH ON_CHANGE\n" +
                "AS select sum(k1), k2, k3 from lt_base_t3 group by k2, k3;");

        AtomicInteger callCount = mockRefreshCallCount();
        LoadJobMVListener.INSTANCE.onTableDataChange(getDb(), getBaseTable("lt_base_t3"));

        Assertions.assertEquals(1, callCount.get(), "a healthy, active MV must still auto-refresh on write");
    }

    @Test
    public void testRelatedMvSetRestoredFromImageKeepsContentsAndToleratesConcurrentAdd() throws Exception {
        starRocksAssert.withTable("CREATE TABLE lt_base_t5 (\n" +
                "   k1 int,\n" +
                "   k2 date,\n" +
                "   k3 string\n" +
                ")\n" +
                "DUPLICATE KEY(k1);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv5\n" +
                "REFRESH ON_CHANGE\n" +
                "AS select sum(k1) as s, k2, k3 from lt_base_t5 group by k2, k3;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv5_nested\n" +
                "REFRESH ON_CHANGE\n" +
                "AS select sum(s), k2 from lt_mv5 group by k2;");

        for (Table original : new Table[] {getBaseTable("lt_base_t5"), getMv("lt_mv5")}) {
            Set<MvId> expected = Sets.newHashSet(original.getRelatedMaterializedViews());
            Assertions.assertFalse(expected.isEmpty());

            Table restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(original), Table.class);
            Set<MvId> relatedMvs = restored.getRelatedMaterializedViews();
            Assertions.assertEquals(expected, relatedMvs, original.getName());

            restored.addRelatedMaterializedView(new MvId(getDb().getId(), 1_000_000L));
            Iterator<MvId> iterator = relatedMvs.iterator();
            iterator.next();
            restored.addRelatedMaterializedView(new MvId(getDb().getId(), 1_000_001L));
            Assertions.assertDoesNotThrow(iterator::next, original.getName());
        }
    }

    @Test
    public void testTriggerSurvivesDanglingIdAndConcurrentAdd() throws Exception {
        starRocksAssert.withTable("CREATE TABLE lt_base_t6 (\n" +
                "   k1 int,\n" +
                "   k2 date,\n" +
                "   k3 string\n" +
                ")\n" +
                "DUPLICATE KEY(k1);");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv6_a\n" +
                "REFRESH ON_CHANGE\n" +
                "AS select sum(k1), k2 from lt_base_t6 group by k2;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv6_b\n" +
                "REFRESH ON_CHANGE\n" +
                "AS select sum(k1), k3 from lt_base_t6 group by k3;");
        Table baseTable = getBaseTable("lt_base_t6");
        MaterializedView mvA = getMv("lt_mv6_a");
        MaterializedView mvB = getMv("lt_mv6_b");
        MvId danglingMvId = new MvId(mvA.getDbId(), 1_000_001L);
        MvId addedDuringTrigger = new MvId(mvA.getDbId(), 1_000_002L);

        // A non-concurrent set: the trigger must not rely on the set tolerating concurrent changes.
        Set<MvId> relatedMvs = new LinkedHashSet<>();
        relatedMvs.add(mvA.getMvId());
        relatedMvs.add(danglingMvId);
        relatedMvs.add(mvB.getMvId());
        Deencapsulation.setField(baseTable, "relatedMaterializedViews", relatedMvs);

        AtomicInteger callCount = new AtomicInteger(0);
        new MockUp<LocalMetastore>() {
            @Mock
            public String refreshMaterializedView(String dbName, String mvName, boolean force,
                                                   EitherOr<PartitionRangeDesc, Set<PListCell>> partitionDesc,
                                                   int priority, boolean mergeRedundant, boolean isManual) {
                if (callCount.incrementAndGet() == 1) {
                    baseTable.addRelatedMaterializedView(addedDuringTrigger);
                }
                return null;
            }
        };
        LoadJobMVListener.INSTANCE.onTableDataChange(getDb(), baseTable);

        Assertions.assertEquals(2, callCount.get(), "every live MV must be triggered");
        Assertions.assertFalse(baseTable.getRelatedMaterializedViews().contains(danglingMvId));
        Assertions.assertTrue(baseTable.getRelatedMaterializedViews().contains(addedDuringTrigger));
    }
}
