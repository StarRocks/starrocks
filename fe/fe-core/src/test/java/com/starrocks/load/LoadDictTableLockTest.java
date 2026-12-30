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

package com.starrocks.load;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.load.streamload.StreamLoadInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.sql.analyzer.PlannerMetaLocker;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.thrift.TFileType;
import com.starrocks.thrift.TStatusCode;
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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

// The dictionary tables dict_mapping reads in a load's column mappings and filter, or in the generated columns of the
// table it loads, are locked while the load is planned.
public class LoadDictTableLockTest {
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

    private static void checkLocks(OlapTable table, String columns, String where, boolean readsDict) throws Exception {
        StreamLoadInfo info = StreamLoadInfo.fromTStreamLoadPutRequest(request(columns, where), loadDb);
        PlannerMetaLocker locker =
                Load.lockTablesToPlan(loadDb, table, info.getColumnExprDescs(), info.getWhereExpr(), -1);
        try {
            Assertions.assertFalse(writable(loadDb, table));
            Assertions.assertEquals(!readsDict, writable(dictDb, dict));
        } finally {
            locker.unlock();
        }
        Assertions.assertTrue(writable(loadDb, table));
        Assertions.assertTrue(writable(dictDb, dict));
    }

    @Test
    public void testLockSet() throws Exception {
        checkLocks(plain, null, null, false);
        checkLocks(plain, "k, v = dict_mapping('dict_db.dict', k)", null, true);
        checkLocks(plain, "k, v", "dict_mapping('dict_db.dict', k) > 1", true);
        checkLocks(generated, null, null, true);
    }

    // A generated column a running schema change is adding is in the full schema only, and loads compute it already.
    @Test
    public void testGeneratedColumnBeingAdded() throws Exception {
        OlapTable altering = Mockito.spy(plain);
        List<Column> fullSchema = new ArrayList<>(plain.getFullSchema());
        fullSchema.add(generated.getColumn("v"));
        Mockito.doReturn(fullSchema).when(altering).getFullSchema();
        checkLocks(altering, null, null, true);
    }

    @Test
    public void testStreamLoadPutWaitsForTheDictionaryLock() {
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(dictDb.getId(), dict.getId(), LockType.WRITE);
        try {
            TStreamLoadPutRequest request = request("k, v = dict_mapping('dict_db.dict', k)", null);
            request.setThrift_rpc_timeout_ms(200);
            TStatusCode status = CompletableFuture.supplyAsync(() -> {
                try {
                    return new FrontendServiceImpl(ExecuteEnv.getInstance()).streamLoadPut(request).getStatus()
                            .getStatus_code();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).join();
            Assertions.assertEquals(TStatusCode.TIMEOUT, status);
        } finally {
            locker.unLockTableWithIntensiveDbLock(dictDb.getId(), dict.getId(), LockType.WRITE);
        }
    }

    // The locks share one timeout: a wait for the dictionary leaves only the rest of it for the destination table.
    @Test
    public void testLocksShareOneTimeout() throws Exception {
        StreamLoadInfo info = StreamLoadInfo.fromTStreamLoadPutRequest(
                request("k, v = dict_mapping('dict_db.dict', k)", null), loadDb);
        Assertions.assertTrue(dictDb.getId() < loadDb.getId(), "the dictionary is locked first");
        Locker locker = new Locker();
        locker.lockTableWithIntensiveDbLock(dictDb.getId(), dict.getId(), LockType.WRITE);
        locker.lockTableWithIntensiveDbLock(loadDb.getId(), plain.getId(), LockType.WRITE);
        boolean dictHeld = true;
        try {
            long startNs = System.nanoTime();
            CompletableFuture<Long> waitedMs = CompletableFuture.supplyAsync(() -> {
                try {
                    Assertions.assertNull(
                            Load.lockTablesToPlan(loadDb, plain, info.getColumnExprDescs(), info.getWhereExpr(), 2000));
                    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            Thread.sleep(1200);
            locker.unLockTableWithIntensiveDbLock(dictDb.getId(), dict.getId(), LockType.WRITE);
            dictHeld = false;
            // 1.2s + 2s if the destination got the whole timeout again.
            long waited = waitedMs.get(30, TimeUnit.SECONDS);
            Assertions.assertTrue(waited >= 1900 && waited < 3000, "waited " + waited + " ms");
            // What was locked before the timeout is released.
            Assertions.assertTrue(writable(dictDb, dict));
        } finally {
            if (dictHeld) {
                locker.unLockTableWithIntensiveDbLock(dictDb.getId(), dict.getId(), LockType.WRITE);
            }
            locker.unLockTableWithIntensiveDbLock(loadDb.getId(), plain.getId(), LockType.WRITE);
        }
    }

    // A dictionary table recreated before it is locked is resolved again; the load does not fail for it.
    @Test
    public void testChangedDictionaryIsResolvedAgain() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        new MockUp<PlannerMetaLocker>() {
            @Mock
            public void lock(Invocation invocation) {
                if (attempts.incrementAndGet() == 1) {
                    throw new StarRocksPlannerException("changed", ErrorType.INTERNAL_ERROR);
                }
                invocation.proceed();
            }
        };
        checkLocks(plain, "k, v = dict_mapping('dict_db.dict', k)", null, true);
        Assertions.assertEquals(2, attempts.get());
    }
}
