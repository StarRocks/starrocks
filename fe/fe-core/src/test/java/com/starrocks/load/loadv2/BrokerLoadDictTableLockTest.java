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

package com.starrocks.load.loadv2;

import com.starrocks.alter.reshard.presplit.PreSplitProfile;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.thrift.TFileType;
import com.starrocks.thrift.TStreamLoadPutRequest;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

// The dictionary tables of other databases that dict_mapping reads in a Broker Load are locked while it is planned,
// along with the whole destination database.
public class BrokerLoadDictTableLockTest {
    private static Database loadDb;
    private static Database dictDb;
    private static OlapTable plain;
    private static OlapTable generated;
    private static OlapTable dict;

    @BeforeAll
    public static void beforeClass() throws Exception {
        UtFrameUtils.createMinStarRocksCluster();
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        StarRocksAssert starRocksAssert = new StarRocksAssert(ctx);
        starRocksAssert.withDatabase("dict_db").withDatabase("load_db");
        starRocksAssert.useDatabase("load_db");
        starRocksAssert.withTable("CREATE TABLE dict_db.dict (k VARCHAR NOT NULL, v BIGINT NOT NULL AUTO_INCREMENT) "
                + "PRIMARY KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE plain (k VARCHAR NOT NULL, v BIGINT) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num' = '1')");
        starRocksAssert.withTable("CREATE TABLE generated (k VARCHAR NOT NULL, "
                + "v BIGINT AS dict_mapping('dict_db.dict', k)) "
                + "DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num' = '1')");
        loadDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("load_db");
        dictDb = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb("dict_db");
        plain = (OlapTable) loadDb.getTable("plain");
        generated = (OlapTable) loadDb.getTable("generated");
        dict = (OlapTable) dictDb.getTable("dict");
    }

    private static TStreamLoadPutRequest request(String columns, String where) {
        TStreamLoadPutRequest request = new TStreamLoadPutRequest();
        request.setDb("load_db");
        request.setTbl("plain");
        request.setUser("root");
        request.setTxnId(1024);
        request.setFileType(TFileType.FILE_STREAM);
        if (columns != null) {
            request.setColumns(columns);
        }
        if (where != null) {
            request.setWhere(where);
        }
        return request;
    }

    // Whether another thread can take the WRITE lock of the table now.
    private static boolean writable(Database db, OlapTable table) {
        return CompletableFuture.supplyAsync(() -> {
            Locker locker = new Locker();
            if (!locker.tryLockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.WRITE, 50,
                    TimeUnit.MILLISECONDS)) {
                return false;
            }
            locker.unLockTableWithIntensiveDbLock(db.getId(), table.getId(), LockType.WRITE);
            return true;
        }).join();
    }

    // Plan a Broker Load into the table, running onPrepare where the loading task is planned.
    private static void planBrokerLoad(OlapTable table, String columns, String where, Runnable onPrepare)
            throws Exception {
        StreamLoadInfo info = StreamLoadInfo.fromTStreamLoadPutRequest(request(columns, where), loadDb);
        BrokerFileGroup fileGroup = Mockito.mock(BrokerFileGroup.class);
        Mockito.when(fileGroup.getColumnExprList()).thenReturn(info.getColumnExprDescs());
        Mockito.when(fileGroup.getWhereExpr()).thenReturn(info.getWhereExpr());
        AtomicInteger prepared = new AtomicInteger();
        new MockUp<LoadLoadingTask>() {
            @Mock
            public void prepare() {
                prepared.incrementAndGet();
                onPrepare.run();
            }
        };
        Deencapsulation.invoke(new BrokerLoadJob(), "buildLoadingTasksUnderReadLock", loadDb,
                List.of(new BrokerLoadJob.PreSplitHookInput(table, List.of(fileGroup), List.of())),
                new BrokerDesc(Map.of()), new PreSplitProfile(), 1024L);
        Assertions.assertEquals(1, prepared.get());
    }

    private static void checkBrokerLoadLocks(OlapTable table, String columns, String where, boolean readsDict)
            throws Exception {
        planBrokerLoad(table, columns, where, () -> {
            // The whole destination database is locked, not only the table loaded.
            Assertions.assertFalse(writable(loadDb, plain));
            Assertions.assertFalse(writable(loadDb, generated));
            Assertions.assertEquals(!readsDict, writable(dictDb, dict));
        });
        Assertions.assertTrue(writable(loadDb, plain));
        Assertions.assertTrue(writable(loadDb, generated));
        Assertions.assertTrue(writable(dictDb, dict));
    }

    @Test
    public void testBrokerLoadLockSet() throws Exception {
        checkBrokerLoadLocks(plain, null, null, false);
        checkBrokerLoadLocks(plain, "k, v = dict_mapping('dict_db.dict', k)", null, true);
        checkBrokerLoadLocks(plain, "k, v", "dict_mapping('dict_db.dict', k) > 1", true);
        checkBrokerLoadLocks(generated, null, null, true);
    }

    // Databases are locked in the order of their ids: the destination is not held while waiting for a dictionary of a
    // database that comes before it.
    @Test
    public void testBrokerLoadLocksDatabasesInOrder() throws Exception {
        Assertions.assertTrue(dictDb.getId() < loadDb.getId());
        CountDownLatch resolved = new CountDownLatch(1);
        new MockUp<PlannerMetaLocker>() {
            @Mock
            public void lock(Invocation invocation) {
                resolved.countDown();
                invocation.proceed();
            }
        };
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(dictDb.getId(), dict.getId(), LockType.WRITE);
        CompletableFuture<Void> planning;
        try {
            planning = CompletableFuture.runAsync(() -> {
                try {
                    planBrokerLoad(plain, "k, v = dict_mapping('dict_db.dict', k)", null, () -> { });
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            Assertions.assertTrue(resolved.await(30, TimeUnit.SECONDS));
            Thread.sleep(300);
            Assertions.assertFalse(planning.isDone());
            Assertions.assertTrue(writable(loadDb, plain));
        } finally {
            locker.unLockTableWithIntensiveDbLock(dictDb.getId(), dict.getId(), LockType.WRITE);
        }
        planning.get(30, TimeUnit.SECONDS);
        Assertions.assertTrue(writable(loadDb, plain));
        Assertions.assertTrue(writable(dictDb, dict));
    }

    // The table locked is the one the name stands for once the locks are held.
    @Test
    public void testBrokerLoadResolvesRecreatedDictionaryAgain() throws Exception {
        String createDict = "CREATE TABLE dict_db.recreated (k VARCHAR NOT NULL, v BIGINT NOT NULL AUTO_INCREMENT) "
                + "PRIMARY KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num' = '1')";
        StarRocksAssert starRocksAssert = new StarRocksAssert(UtFrameUtils.createDefaultCtx());
        starRocksAssert.withTable(createDict);
        OlapTable before = (OlapTable) dictDb.getTable("recreated");
        AtomicInteger attempts = new AtomicInteger();
        new MockUp<PlannerMetaLocker>() {
            @Mock
            public void lock(Invocation invocation) throws Exception {
                if (attempts.incrementAndGet() == 1) {
                    starRocksAssert.dropTable("dict_db.recreated");
                    starRocksAssert.withTable(createDict);
                }
                invocation.proceed();
            }
        };
        planBrokerLoad(plain, "k, v = dict_mapping('dict_db.recreated', k)", null, () -> {
            OlapTable current = (OlapTable) dictDb.getTable("recreated");
            Assertions.assertNotSame(before, current);
            Assertions.assertFalse(writable(dictDb, current));
        });
        Assertions.assertTrue(attempts.get() >= 2);
        Assertions.assertTrue(writable(dictDb, (OlapTable) dictDb.getTable("recreated")));
    }
}
