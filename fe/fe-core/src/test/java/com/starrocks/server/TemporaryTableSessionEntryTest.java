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

package com.starrocks.server;

import com.starrocks.catalog.Database;
import com.starrocks.common.FeConstants;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectScheduler;
import com.starrocks.qe.StmtExecutor;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.thrift.TListSessionsOptions;
import com.starrocks.thrift.TListSessionsRequest;
import com.starrocks.thrift.TListSessionsResponse;
import com.starrocks.thrift.TSessionInfo;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

// What a frontend keeps for a session in TemporaryTableMgr once the session's temporary tables are dropped. The leader
// removes its own entry for a session, without journaling that, when it cleans the session up; the other frontends see
// only the replayed drops of the session's tables.
public class TemporaryTableSessionEntryTest {
    private static final String DB = "temporary_table_session_entry";

    private ConnectContext connectContext;
    private StarRocksAssert starRocksAssert;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
        if (ExecuteEnv.getInstance().getScheduler() == null) {
            ExecuteEnv.setup();
        }
        new StarRocksAssert(UtFrameUtils.createDefaultCtx()).withDatabase(DB);
    }

    @BeforeEach
    public void setUp() throws Exception {
        // a new session for every test
        connectContext = UtFrameUtils.createDefaultCtx();
        connectContext.setConnectionId(ExecuteEnv.getInstance().getScheduler().getNextConnectionId());
        starRocksAssert = new StarRocksAssert(connectContext).useDatabase(DB);
    }

    @AfterEach
    public void tearDown() {
        // does nothing unless a test failed while the session was connected
        ExecuteEnv.getInstance().getScheduler().unregisterConnection(connectContext);
    }

    @Test
    public void testReplayedDropOfLastTableRemovesSession() throws Exception {
        UUID sessionId = connectContext.getSessionId();
        TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
        createTemporaryTable("t1");
        createTemporaryTable("t2");

        replayDrop("t1");
        Assertions.assertTrue(temporaryTableMgr.tableExists(sessionId, getDb().getId(), "t2"));

        // The session is not connected to this frontend, and the replayed drop of its last table leaves no entry.
        replayDrop("t2");
        Assertions.assertFalse(temporaryTableMgr.sessionExists(sessionId));
        Assertions.assertFalse(temporaryTableMgr.listSessions().containsKey(sessionId));
    }

    @Test
    public void testConnectedSessionKeepsEntryUntilItDisconnects() throws Exception {
        UUID sessionId = connectContext.getSessionId();
        TemporaryTableMgr temporaryTableMgr = GlobalStateMgr.getCurrentState().getTemporaryTableMgr();
        ConnectScheduler scheduler = ExecuteEnv.getInstance().getScheduler();
        Assertions.assertTrue(scheduler.registerConnection(connectContext).first);
        createTemporaryTable("t1");

        // The entry stays, empty, while the session is connected to this frontend: this frontend keeps reporting the
        // session alive to the leader's TemporaryTableCleaner.
        replayDrop("t1");
        Assertions.assertTrue(temporaryTableMgr.sessionExists(sessionId));
        Assertions.assertTrue(listAliveSessions().contains(sessionId.toString()));

        // The session disconnects. On a follower, the cleanup that triggers runs on the leader and changes nothing
        // here (mocked below): the session has no table left to drop. The entry goes all the same.
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute() {
            }
        };
        scheduler.unregisterConnection(connectContext);
        Assertions.assertFalse(temporaryTableMgr.sessionExists(sessionId));
    }

    private Database getDb() {
        return GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(DB);
    }

    private void createTemporaryTable(String name) throws Exception {
        starRocksAssert.withTemporaryTable("create temporary table " + name + "(k1 int) duplicate key(k1) " +
                "distributed by hash(k1) buckets 1 properties('replication_num'='1')");
    }

    // Replays the drop of one of the session's temporary tables as a follower does.
    private void replayDrop(String name) {
        Database db = getDb();
        Long tableId = GlobalStateMgr.getCurrentState().getTemporaryTableMgr()
                .getTable(connectContext.getSessionId(), db.getId(), name);
        Assertions.assertNotNull(tableId);
        GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.FOLLOWER);
        try {
            GlobalStateMgr.getCurrentState().getLocalMetastore().replayDropTable(db, tableId, false);
        } finally {
            GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.LEADER);
        }
    }

    // The sessions this frontend reports alive to the leader's TemporaryTableCleaner.
    private static Set<String> listAliveSessions() throws Exception {
        TListSessionsOptions options = new TListSessionsOptions();
        options.setTemporary_table_only(true);
        TListSessionsRequest request = new TListSessionsRequest();
        request.setOptions(options);
        TListSessionsResponse response = new FrontendServiceImpl(ExecuteEnv.getInstance()).listSessions(request);
        return response.getSessions().stream().map(TSessionInfo::getSession_id).collect(Collectors.toSet());
    }
}
