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
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.persist.gson.GsonUtils;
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

import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

public class LoadJobMVListenerTest extends MVTestBase {

    private static Database getDb() {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB_NAME);
    }

    private static Table getBaseTable(String tableName) {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(DB_NAME, tableName);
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
                "REFRESH ASYNC\n" +
                "AS select sum(k1) as s, k2, k3 from lt_base_t5 group by k2, k3;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv5_nested\n" +
                "REFRESH ASYNC\n" +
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
                "REFRESH ASYNC\n" +
                "AS select sum(k1), k2 from lt_base_t6 group by k2;");
        starRocksAssert.withMaterializedView("CREATE MATERIALIZED VIEW lt_mv6_b\n" +
                "REFRESH ASYNC\n" +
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
