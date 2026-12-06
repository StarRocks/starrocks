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

package com.starrocks.qe;

import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authentication.UserIdentityUtils;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.NativeAccessController;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksHttpException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.http.HttpConnectContext;
import com.starrocks.http.rest.ExecuteSqlAction;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.FrontendServiceImpl;
import com.starrocks.sql.ast.CreateUserStmt;
import com.starrocks.sql.ast.SetUserPropertyStmt;
import com.starrocks.sql.ast.SetUserPropertyVar;
import com.starrocks.sql.ast.ShowProcesslistStmt;
import com.starrocks.thrift.TAuthInfo;
import com.starrocks.thrift.TListConnectionRequest;
import com.starrocks.thrift.TListConnectionResponse;
import com.starrocks.utframe.StarRocksAssert;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ConnectionTest {
    private static final Logger LOG = LoggerFactory.getLogger(ConnectionTest.class);
    private static StarRocksAssert starRocksAssert;
    private static int connectionId = 100;
    private static int uniqueUserId = 0;

    @BeforeAll
    public static void beforeClass() throws Exception {
        FeConstants.runningUnitTest = true;
        UtFrameUtils.createMinStarRocksCluster();
        ConnectContext connectContext = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        starRocksAssert = new StarRocksAssert(connectContext);

        String createUserSql = "CREATE USER 'test' IDENTIFIED BY ''";
        CreateUserStmt createUserStmt =
                (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(createUserSql, starRocksAssert.getCtx());
        AuthenticationMgr authenticationManager =
                starRocksAssert.getCtx().getGlobalStateMgr().getAuthenticationMgr();
        authenticationManager.createUser(createUserStmt);

        createUserSql = "CREATE USER 'test01' IDENTIFIED BY ''";
        createUserStmt =
                (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(createUserSql, starRocksAssert.getCtx());
        authenticationManager =
                starRocksAssert.getCtx().getGlobalStateMgr().getAuthenticationMgr();
        authenticationManager.createUser(createUserStmt);
    }

    private ConnectContext createConnectContextForUser(String qualifiedName) {
        ConnectContext context = new ConnectContext();
        context.setQualifiedUser(qualifiedName);
        context.setCurrentUserIdentity(new UserIdentity(qualifiedName, "%"));
        context.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        context.setConnectionId(connectionId++);

        return context;
    }

    private static String nextUserName(String prefix) {
        return prefix + "_" + (++uniqueUserId);
    }

    private void ensureUserExists(String userName) throws Exception {
        String createUserSql = String.format("CREATE USER '%s' IDENTIFIED BY ''", userName);
        CreateUserStmt createUserStmt =
                (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(createUserSql, starRocksAssert.getCtx());
        GlobalStateMgr.getCurrentState().getAuthenticationMgr().createUser(createUserStmt);
    }

    private List<Pair<String, String>> buildPropertyPairs(SetUserPropertyStmt stmt) {
        List<Pair<String, String>> properties = new ArrayList<>();
        for (SetUserPropertyVar property : stmt.getPropertyList()) {
            properties.add(Pair.create(property.getPropertyKey(), property.getPropertyValue()));
        }
        return properties;
    }

    private void setUserMaxConnections(String userName, long maxConn) throws Exception {
        String sql = String.format("set property for '%s' 'max_user_connections' = '%d'", userName, maxConn);
        SetUserPropertyStmt setUserPropertyStmt =
                (SetUserPropertyStmt) UtFrameUtils.parseStmtWithNewParser(sql, starRocksAssert.getCtx());
        GlobalStateMgr.getCurrentState().getAuthenticationMgr()
                .updateUserProperty(userName, buildPropertyPairs(setUserPropertyStmt));
    }

    private int getUserConnCount(ConnectScheduler scheduler, String userName) {
        AtomicInteger counter = scheduler.getUserConnectionMap().get(userName);
        return counter == null ? 0 : counter.get();
    }

    private int totalTrackedConnections(ConnectScheduler scheduler) {
        return scheduler.getUserConnectionMap().values().stream().mapToInt(AtomicInteger::get).sum();
    }

    @Test
    public void testConnectionReachSystemLimit() {
        Config.qe_max_connection = 1;
        ExecuteEnv.setup();
        Pair<Boolean, String> result =
                ExecuteEnv.getInstance().getScheduler()
                        .registerConnection(createConnectContextForUser("test"));
        Assertions.assertTrue(result.first);
        result = ExecuteEnv.getInstance().getScheduler()
                .registerConnection(createConnectContextForUser("test"));
        Assertions.assertFalse(result.first);
        Assertions.assertTrue(result.second.contains("Reach cluster-wide connection limit"));
    }


    @Test
    public void testConnectionReachUserLimit() throws Exception {
        Config.qe_max_connection = 100;
        ExecuteEnv.setup();
        String sql = "set property for 'test' 'max_user_connections' = '1'";
        SetUserPropertyStmt setUserPropertyStmt =
                (SetUserPropertyStmt) UtFrameUtils.parseStmtWithNewParser(sql, starRocksAssert.getCtx());
        GlobalStateMgr.getCurrentState().getAuthenticationMgr()
                .updateUserProperty("test", buildPropertyPairs(setUserPropertyStmt));

        Pair<Boolean, String> result =
                ExecuteEnv.getInstance().getScheduler()
                        .registerConnection(createConnectContextForUser("test"));
        Assertions.assertTrue(result.first);
        result = ExecuteEnv.getInstance().getScheduler()
                .registerConnection(createConnectContextForUser("test"));
        Assertions.assertFalse(result.first);
        Assertions.assertTrue(result.second.contains("Reach user-level"));
    }

    private HttpConnectContext createHttpConnectContextForUser(String qualifiedName) {
        HttpConnectContext context = new HttpConnectContext();
        context.setQualifiedUser(qualifiedName);
        context.setCurrentUserIdentity(new UserIdentity(qualifiedName, "%"));
        context.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        context.setConnectionId(connectionId++);

        return context;
    }

    @Test
    public void testHttpConnectContextReachLimit() {
        ExecuteSqlAction executeSqlAction = new ExecuteSqlAction(null);
        Config.qe_max_connection = 1;
        ExecuteEnv.setup();

        Deencapsulation.invoke(executeSqlAction,
                "registerContextOnce",
                "select 1",
                createHttpConnectContextForUser("test"));
        try {
            Deencapsulation.invoke(executeSqlAction,
                    "registerContextOnce",
                    "select 1",
                    createHttpConnectContextForUser("test"));
        } catch (StarRocksHttpException e) {
            Assertions.assertTrue(e.getMessage().contains("Reach cluster-wide connection limit"));
        }

        // reset
        Config.qe_max_connection = 4096;
        ExecuteEnv.setup();
    }

    @Test
    public void testShowProcessListForUser() {
        String sql = "show processlist for 'test'";
        ExecuteEnv.setup();
        ExecuteEnv.getInstance().getScheduler().registerConnection(createConnectContextForUser("test"));
        ExecuteEnv.getInstance().getScheduler().registerConnection(createConnectContextForUser("test01"));
        ShowProcesslistStmt stmt = (ShowProcesslistStmt) com.starrocks.sql.parser.SqlParser.parse(sql,
                starRocksAssert.getCtx().getSessionVariable()).get(0);
        com.starrocks.sql.analyzer.Analyzer.analyze(stmt, starRocksAssert.getCtx());
        starRocksAssert.getCtx().setCurrentUserIdentity(new UserIdentity("test", "%"));
        ShowResultSet resultSet = ShowExecutor.execute(stmt, starRocksAssert.getCtx());
        Assertions.assertEquals(1, resultSet.getResultRows().size());
        Assertions.assertTrue(resultSet.getResultRows().get(0).contains("test"));

        ShowProcesslistStmt showProcesslistStmt = new ShowProcesslistStmt(true);
        Assertions.assertNull(showProcesslistStmt.getForUser());
    }

    @Test
    public void testListConnections() throws Exception {
        Config.qe_max_connection = 1000;
        ExecuteEnv.setup();
        ConnectScheduler connectScheduler = ExecuteEnv.getInstance().getScheduler();

        connectScheduler.registerConnection(createConnectContextForUser("u1"));
        connectScheduler.registerConnection(createConnectContextForUser("u2"));

        FrontendServiceImpl impl = new FrontendServiceImpl(ExecuteEnv.getInstance());
        TListConnectionRequest request = new TListConnectionRequest();

        TAuthInfo tAuthInfo = new TAuthInfo();
        tAuthInfo.setCurrent_user_ident(UserIdentityUtils.toThrift(UserIdentity.ROOT));
        request.setAuth_info(tAuthInfo);
        request.setFor_user(null);
        request.setShow_full(false);

        TListConnectionResponse response = impl.listConnections(request);
        Assertions.assertEquals(2, response.getConnections().size());

        tAuthInfo = new TAuthInfo();
        tAuthInfo.setCurrent_user_ident(UserIdentityUtils.toThrift(UserIdentity.ROOT));
        request.setAuth_info(tAuthInfo);
        request.setFor_user("u2");
        request.setShow_full(false);
        response = impl.listConnections(request);
        Assertions.assertEquals(1, response.getConnections().size());

        tAuthInfo = new TAuthInfo();
        tAuthInfo.setCurrent_user_ident(UserIdentityUtils.toThrift(UserIdentity.ROOT));
        request.setAuth_info(tAuthInfo);
        request.setFor_user("u3");
        request.setShow_full(false);
        response = impl.listConnections(request);
        Assertions.assertEquals(0, response.getConnectionsSize());

        UserIdentity userIdentity = UserIdentity.createAnalyzedUserIdentWithDomain("u2", "test");
        tAuthInfo = new TAuthInfo();
        tAuthInfo.setCurrent_user_ident(UserIdentityUtils.toThrift(userIdentity));
        request.setAuth_info(tAuthInfo);
        request.setFor_user("u2");
        request.setShow_full(false);
        response = impl.listConnections(request);
        Assertions.assertEquals(1, response.getConnections().size());

        new MockUp<NativeAccessController>() {
            @Mock
            public void checkSystemAction(ConnectContext context, PrivilegeType privilegeType)
                    throws AccessDeniedException {
                throw new AccessDeniedException();
            }
        };

        userIdentity = UserIdentity.createAnalyzedUserIdentWithDomain("u1", "test");
        tAuthInfo = new TAuthInfo();
        tAuthInfo.setCurrent_user_ident(UserIdentityUtils.toThrift(userIdentity));
        request.setAuth_info(tAuthInfo);
        request.setFor_user("u2");
        request.setShow_full(false);
        response = impl.listConnections(request);
        Assertions.assertEquals(0, response.getConnectionsSize());
    }

    @Test
    public void testConnectionSetAuthFromThrift() throws Exception {
        ConnectContext context = new ConnectContext();
        TAuthInfo tAuthInfo = new TAuthInfo();
        tAuthInfo.setUser("user");
        tAuthInfo.setUser_ip("%");
        UserIdentityUtils.setAuthInfoFromThrift(context, tAuthInfo);
        Assertions.assertEquals("user", context.getCurrentUserIdentity().getUser());
    }

    @Test
    public void testGetCurrentConnectionMap() {
        Config.qe_max_connection = 1000;
        ExecuteEnv.setup();
        ConnectScheduler connectScheduler = ExecuteEnv.getInstance().getScheduler();
        ConnectContext conn1 = createConnectContextForUser("u1");
        ConnectContext conn2 = createConnectContextForUser("u2");
        connectScheduler.registerConnection(conn1);
        connectScheduler.registerConnection(conn2);
        Map<Long, ConnectContext> currentConnectionMap = connectScheduler.getCurrentConnectionMap();
        Assertions.assertEquals(2, currentConnectionMap.size());
        connectScheduler.unregisterConnection(conn1);
        Assertions.assertEquals(1, currentConnectionMap.size());
        connectScheduler.unregisterConnection(conn2);
        Assertions.assertEquals(0, currentConnectionMap.size());
    }

    @Test
    public void testRejectConnectionIdCollisionWithoutStatsDrift() {
        ConnectScheduler scheduler = new ConnectScheduler(10);
        ConnectContext original = createConnectContextForUser("u1");
        ConnectContext collision = createConnectContextForUser("u2");
        collision.setConnectionId(original.getConnectionId());
        try {
            Assertions.assertTrue(scheduler.registerConnection(original).first);
            Pair<Boolean, String> result = scheduler.registerConnection(collision);
            Assertions.assertFalse(result.first);
            Assertions.assertTrue(result.second.contains("already in use"));
            Assertions.assertSame(original, scheduler.getContext(original.getConnectionId()));
            Assertions.assertEquals(1, scheduler.getConnectionNum());
            Assertions.assertEquals(1, scheduler.getTotalConnCount());
            Assertions.assertEquals(1, totalTrackedConnections(scheduler));

            scheduler.unregisterConnection(collision);
            Assertions.assertSame(original, scheduler.getContext(original.getConnectionId()));
        } finally {
            scheduler.unregisterConnection(collision);
            scheduler.unregisterConnection(original);
        }
        Assertions.assertEquals(0, scheduler.getConnectionNum());
        Assertions.assertEquals(0, totalTrackedConnections(scheduler));
    }

    @Test
    public void testSameContextRegistrationIsIdempotent() {
        ConnectScheduler scheduler = new ConnectScheduler(10);
        ConnectContext context = createConnectContextForUser("u1");
        try {
            Assertions.assertTrue(scheduler.registerConnection(context).first);
            Assertions.assertTrue(scheduler.registerConnection(context).first);
            Assertions.assertEquals(1, scheduler.getConnectionNum());
            Assertions.assertEquals(1, totalTrackedConnections(scheduler));
        } finally {
            scheduler.unregisterConnection(context);
        }
    }

    @Test
    public void testCollisionDoesNotConsumeGlobalLimit() {
        ConnectScheduler scheduler = new ConnectScheduler(2);
        ConnectContext original = createConnectContextForUser("u1");
        ConnectContext collision = createConnectContextForUser("u2");
        ConnectContext unique = createConnectContextForUser("u3");
        ConnectContext overLimit = createConnectContextForUser("u4");
        collision.setConnectionId(original.getConnectionId());
        try {
            Assertions.assertTrue(scheduler.registerConnection(original).first);
            Assertions.assertFalse(scheduler.registerConnection(collision).first);
            Assertions.assertTrue(scheduler.registerConnection(unique).first);

            Pair<Boolean, String> limitResult = scheduler.registerConnection(overLimit);
            Assertions.assertFalse(limitResult.first);
            Assertions.assertTrue(limitResult.second.contains("Reach cluster-wide"));
            Assertions.assertEquals(2, scheduler.getConnectionNum());
            Assertions.assertEquals(2, scheduler.getTotalConnCount());
            Assertions.assertEquals(2, totalTrackedConnections(scheduler));
        } finally {
            scheduler.unregisterConnection(overLimit);
            scheduler.unregisterConnection(unique);
            scheduler.unregisterConnection(collision);
            scheduler.unregisterConnection(original);
        }
    }

    @Test
    public void testCollisionDoesNotConsumeUserLimit() throws Exception {
        String limitedUser = nextUserName("collision_limited_user");
        ensureUserExists(limitedUser);
        setUserMaxConnections(limitedUser, 1);

        ConnectScheduler scheduler = new ConnectScheduler(10);
        ConnectContext original = createConnectContextForUser("u1");
        ConnectContext collisionForLimitedUser = createConnectContextForUser(limitedUser);
        ConnectContext firstUniqueForLimitedUser = createConnectContextForUser(limitedUser);
        ConnectContext secondUniqueForLimitedUser = createConnectContextForUser(limitedUser);
        collisionForLimitedUser.setConnectionId(original.getConnectionId());
        try {
            Assertions.assertTrue(scheduler.registerConnection(original).first);
            Pair<Boolean, String> collisionResult = scheduler.registerConnection(collisionForLimitedUser);
            Assertions.assertFalse(collisionResult.first);
            Assertions.assertEquals(0, getUserConnCount(scheduler, limitedUser));
            Assertions.assertTrue(scheduler.registerConnection(firstUniqueForLimitedUser).first);
            Pair<Boolean, String> limitResult = scheduler.registerConnection(secondUniqueForLimitedUser);
            Assertions.assertFalse(limitResult.first);
            Assertions.assertTrue(limitResult.second.contains("Reach user-level"));
            Assertions.assertEquals(1, getUserConnCount(scheduler, limitedUser));
        } finally {
            scheduler.unregisterConnection(secondUniqueForLimitedUser);
            scheduler.unregisterConnection(firstUniqueForLimitedUser);
            scheduler.unregisterConnection(collisionForLimitedUser);
            scheduler.unregisterConnection(original);
        }
    }

    @Test
    public void testConcurrentSameIdRegistrationKeepsSingleOwner() throws Exception {
        ConnectScheduler scheduler = new ConnectScheduler(10);
        ConnectContext first = createConnectContextForUser("u1");
        ConnectContext second = createConnectContextForUser("u1");
        second.setConnectionId(first.getConnectionId());
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Pair<Boolean, String>> firstResult = executor.submit(() -> {
                start.await();
                return scheduler.registerConnection(first);
            });
            Future<Pair<Boolean, String>> secondResult = executor.submit(() -> {
                start.await();
                return scheduler.registerConnection(second);
            });
            start.countDown();

            int successfulRegistrations = (firstResult.get().first ? 1 : 0) + (secondResult.get().first ? 1 : 0);
            Assertions.assertEquals(1, successfulRegistrations);
            Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());
            Assertions.assertEquals(1, scheduler.getConnectionNum());
            Assertions.assertEquals(1, totalTrackedConnections(scheduler));
            ConnectContext owner = scheduler.getContext(first.getConnectionId());
            Assertions.assertTrue(owner == first || owner == second);
        } finally {
            scheduler.unregisterConnection(first);
            scheduler.unregisterConnection(second);
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testNextConnectionIdSkipsLiveIdAfterWrap() throws Exception {
        ConnectScheduler scheduler = new ConnectScheduler(10);
        scheduler.setNextConnectionId(1 << 24);
        int wrappedId = scheduler.getNextConnectionId();
        ConnectContext live = createConnectContextForUser("u1");
        live.setConnectionId(wrappedId);
        try {
            Assertions.assertTrue(scheduler.registerConnection(live).first);
            scheduler.setNextConnectionId(1 << 24);
            Assertions.assertNotEquals(wrappedId, scheduler.getNextConnectionId());
        } finally {
            scheduler.unregisterConnection(live);
        }
    }

    @Test
    public void testConnectionIdNamespaceExhaustion() throws Exception {
        ConnectScheduler scheduler = new ConnectScheduler(10, 2);
        ConnectContext first = createConnectContextForUser("u1");
        ConnectContext second = createConnectContextForUser("u2");
        try {
            first.setConnectionId(scheduler.getNextConnectionId());
            Assertions.assertTrue(scheduler.registerConnection(first).first);
            second.setConnectionId(scheduler.getNextConnectionId());
            Assertions.assertTrue(scheduler.registerConnection(second).first);

            Assertions.assertThrows(ConnectScheduler.ConnectionIdExhaustedException.class,
                    scheduler::getNextConnectionId);
        } finally {
            scheduler.unregisterConnection(first);
            scheduler.unregisterConnection(second);
        }
    }

    @Test
    public void testConcurrentAllocationAndRegistrationAcrossWrap() throws Exception {
        ConnectScheduler scheduler = new ConnectScheduler(10);
        scheduler.setNextConnectionId((1 << 24) - 1);
        ConnectContext first = createConnectContextForUser("u1");
        ConnectContext second = createConnectContextForUser("u2");
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CyclicBarrier allocated = new CyclicBarrier(2);
        try {
            Future<Integer> firstId = executor.submit(() -> {
                int id = scheduler.getNextConnectionId();
                first.setConnectionId(id);
                allocated.await();
                Assertions.assertTrue(scheduler.registerConnection(first).first);
                return id;
            });
            Future<Integer> secondId = executor.submit(() -> {
                int id = scheduler.getNextConnectionId();
                second.setConnectionId(id);
                allocated.await();
                Assertions.assertTrue(scheduler.registerConnection(second).first);
                return id;
            });

            int firstAllocatedId = firstId.get();
            int secondAllocatedId = secondId.get();
            Assertions.assertNotEquals(firstAllocatedId, secondAllocatedId);
            Assertions.assertSame(first, scheduler.getContext(firstAllocatedId));
            Assertions.assertSame(second, scheduler.getContext(secondAllocatedId));
        } finally {
            scheduler.unregisterConnection(first);
            scheduler.unregisterConnection(second);
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testOnUserChangedUpdatesCounters() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("change_user_a");
        String userB = nextUserName("change_user_b");
        ensureUserExists(userA);
        ensureUserExists(userB);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext ctx = createConnectContextForUser(userA);

        Pair<Boolean, String> registerResult = scheduler.registerConnection(ctx);
        Assertions.assertTrue(registerResult.first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));
        Assertions.assertEquals(0, getUserConnCount(scheduler, userB));
        Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());
        Assertions.assertEquals(1, totalTrackedConnections(scheduler));

        ctx.setQualifiedUser(userB);
        ctx.setCurrentUserIdentity(new UserIdentity(userB, "%"));
        Pair<Boolean, String> changeResult = scheduler.onUserChanged(ctx, userA, userB);
        Assertions.assertTrue(changeResult.first);
        Assertions.assertEquals(0, getUserConnCount(scheduler, userA));
        Assertions.assertEquals(1, getUserConnCount(scheduler, userB));
        Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());
        Assertions.assertEquals(1, totalTrackedConnections(scheduler));

        ctx.setQualifiedUser(userA);
        ctx.setCurrentUserIdentity(new UserIdentity(userA, "%"));
        changeResult = scheduler.onUserChanged(ctx, userB, userA);
        Assertions.assertTrue(changeResult.first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));
        Assertions.assertEquals(0, getUserConnCount(scheduler, userB));
        Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());
        Assertions.assertEquals(1, totalTrackedConnections(scheduler));

        scheduler.unregisterConnection(ctx);
        Assertions.assertEquals(0, scheduler.getCurrentConnectionMap().size());
        Assertions.assertEquals(0, totalTrackedConnections(scheduler));
        Assertions.assertTrue(scheduler.getUserConnectionMap().values().stream().allMatch(counter -> counter.get() >= 0));
    }

    @Test
    public void testOnUserChangedRespectsUserLimit() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("limit_user_a");
        String userB = nextUserName("limit_user_b");
        ensureUserExists(userA);
        ensureUserExists(userB);
        setUserMaxConnections(userB, 1);

        ConnectScheduler scheduler = new ConnectScheduler(100);

        ConnectContext primaryCtx = createConnectContextForUser(userA);
        Assertions.assertTrue(scheduler.registerConnection(primaryCtx).first);

        ConnectContext occupiedCtx = createConnectContextForUser(userB);
        Assertions.assertTrue(scheduler.registerConnection(occupiedCtx).first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userB));

        primaryCtx.setQualifiedUser(userB);
        primaryCtx.setCurrentUserIdentity(new UserIdentity(userB, "%"));
        Pair<Boolean, String> changeResult = scheduler.onUserChanged(primaryCtx, userA, userB);
        Assertions.assertFalse(changeResult.first);
        Assertions.assertNotNull(changeResult.second);
        Assertions.assertTrue(changeResult.second.contains("Reach user-level"));
        Assertions.assertEquals(1, getUserConnCount(scheduler, userB));
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));
        Assertions.assertEquals(2, totalTrackedConnections(scheduler));
        Assertions.assertEquals(2, scheduler.getCurrentConnectionMap().size());

        // revert context state to original user, as MysqlProto.changeUser would do on failure
        primaryCtx.setQualifiedUser(userA);
        primaryCtx.setCurrentUserIdentity(new UserIdentity(userA, "%"));

        scheduler.unregisterConnection(primaryCtx);
        scheduler.unregisterConnection(occupiedCtx);
        Assertions.assertEquals(0, scheduler.getCurrentConnectionMap().size());
        Assertions.assertEquals(0, totalTrackedConnections(scheduler));
    }

    @Test
    public void testOnUserChangedWithNullNewUser() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("null_user_a");
        ensureUserExists(userA);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext ctx = createConnectContextForUser(userA);

        Pair<Boolean, String> registerResult = scheduler.registerConnection(ctx);
        Assertions.assertTrue(registerResult.first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));

        // Test with null new user
        Pair<Boolean, String> changeResult = scheduler.onUserChanged(ctx, userA, null);
        Assertions.assertFalse(changeResult.first);
        Assertions.assertNotNull(changeResult.second);
        Assertions.assertTrue(changeResult.second.contains("new qualifiedUser is null"));
        
        // Verify original state is preserved
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));
        Assertions.assertEquals(1, totalTrackedConnections(scheduler));
        Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());

        scheduler.unregisterConnection(ctx);
    }

    @Test
    public void testOnUserChangedWithSameUser() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("same_user_a");
        ensureUserExists(userA);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext ctx = createConnectContextForUser(userA);

        Pair<Boolean, String> registerResult = scheduler.registerConnection(ctx);
        Assertions.assertTrue(registerResult.first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));

        // Test with same user (should succeed but no state change)
        Pair<Boolean, String> changeResult = scheduler.onUserChanged(ctx, userA, userA);
        Assertions.assertTrue(changeResult.first);
        Assertions.assertNull(changeResult.second);
        
        // Verify state remains unchanged
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));
        Assertions.assertEquals(1, totalTrackedConnections(scheduler));
        Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());

        scheduler.unregisterConnection(ctx);
    }

    @Test
    public void testOnUserChangedWithNonExistentOldUser() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("non_existent_old_a");
        String userB = nextUserName("non_existent_old_b");
        ensureUserExists(userA);
        ensureUserExists(userB);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext ctx = createConnectContextForUser(userA);

        Pair<Boolean, String> registerResult = scheduler.registerConnection(ctx);
        Assertions.assertTrue(registerResult.first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));

        // Test with non-existent old user (should still succeed)
        Pair<Boolean, String> changeResult = scheduler.onUserChanged(ctx, "non_existent_user", userB);
        Assertions.assertTrue(changeResult.first);
        
        // Verify new user counter is incremented, old user counter remains unchanged
        // because the old user didn't exist in the counter map
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA)); // Still 1 because old user didn't exist
        Assertions.assertEquals(1, getUserConnCount(scheduler, userB)); // New user counter incremented
        Assertions.assertEquals(2, totalTrackedConnections(scheduler)); // Both users have connections
        Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());

        scheduler.unregisterConnection(ctx);
    }

    @Test
    public void testOnUserChangedWithNegativeCounterRecovery() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("negative_counter_a");
        String userB = nextUserName("negative_counter_b");
        ensureUserExists(userA);
        ensureUserExists(userB);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext ctx = createConnectContextForUser(userA);

        Pair<Boolean, String> registerResult = scheduler.registerConnection(ctx);
        Assertions.assertTrue(registerResult.first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));

        // Manually create a negative counter scenario by manipulating the internal state
        // This simulates a race condition or bug where counter goes negative
        AtomicInteger userACounter = scheduler.getUserConnectionMap().get(userA);
        userACounter.set(-1); // Force negative counter

        // Now try to change user - should handle negative counter gracefully
        Pair<Boolean, String> changeResult = scheduler.onUserChanged(ctx, userA, userB);
        Assertions.assertTrue(changeResult.first);
        
        // Verify counters are correct after recovery
        Assertions.assertEquals(0, getUserConnCount(scheduler, userA)); // Should be reset to 0
        Assertions.assertEquals(1, getUserConnCount(scheduler, userB));
        Assertions.assertEquals(1, totalTrackedConnections(scheduler));
        Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());

        scheduler.unregisterConnection(ctx);
    }

    @Test
    public void testOnUserChangedWithMissingOldUserCounter() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("missing_counter_a");
        String userB = nextUserName("missing_counter_b");
        ensureUserExists(userA);
        ensureUserExists(userB);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext ctx = createConnectContextForUser(userA);

        Pair<Boolean, String> registerResult = scheduler.registerConnection(ctx);
        Assertions.assertTrue(registerResult.first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));

        // Manually remove the counter to simulate missing counter scenario
        scheduler.getUserConnectionMap().remove(userA);

        // Now try to change user - should handle missing counter gracefully
        Pair<Boolean, String> changeResult = scheduler.onUserChanged(ctx, userA, userB);
        Assertions.assertTrue(changeResult.first);
        
        // Verify new user counter is still incremented correctly
        Assertions.assertEquals(0, getUserConnCount(scheduler, userA));
        Assertions.assertEquals(1, getUserConnCount(scheduler, userB));
        Assertions.assertEquals(1, totalTrackedConnections(scheduler));
        Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());

        scheduler.unregisterConnection(ctx);
    }

    @Test
    public void testOnUserChangedConcurrentModification() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("concurrent_a");
        String userB = nextUserName("concurrent_b");
        String userC = nextUserName("concurrent_c");
        ensureUserExists(userA);
        ensureUserExists(userB);
        ensureUserExists(userC);
        setUserMaxConnections(userB, 1); // Set userB limit to 1

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext ctx1 = createConnectContextForUser(userA);
        ConnectContext ctx2 = createConnectContextForUser(userB);

        // Register both connections
        Assertions.assertTrue(scheduler.registerConnection(ctx1).first);
        Assertions.assertTrue(scheduler.registerConnection(ctx2).first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));
        Assertions.assertEquals(1, getUserConnCount(scheduler, userB));

        // Simulate concurrent user changes
        // ctx1 changes from userA to userB (should fail due to userB limit)
        ctx1.setQualifiedUser(userB);
        ctx1.setCurrentUserIdentity(new UserIdentity(userB, "%"));
        Pair<Boolean, String> changeResult1 = scheduler.onUserChanged(ctx1, userA, userB);
        
        // ctx2 changes from userB to userC (should succeed)
        ctx2.setQualifiedUser(userC);
        ctx2.setCurrentUserIdentity(new UserIdentity(userC, "%"));
        Pair<Boolean, String> changeResult2 = scheduler.onUserChanged(ctx2, userB, userC);

        // Verify results
        Assertions.assertFalse(changeResult1.first); // Should fail due to userB limit
        Assertions.assertTrue(changeResult2.first);  // Should succeed

        // Verify final state
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA)); // ctx1 reverted
        Assertions.assertEquals(0, getUserConnCount(scheduler, userB)); // ctx2 moved to userC
        Assertions.assertEquals(1, getUserConnCount(scheduler, userC)); // ctx2 succeeded
        Assertions.assertEquals(2, totalTrackedConnections(scheduler)); // Both connections tracked
        Assertions.assertEquals(2, scheduler.getCurrentConnectionMap().size());

        scheduler.unregisterConnection(ctx1);
        scheduler.unregisterConnection(ctx2);
    }

    @Test
    public void testOnUserChangedStateConsistencyAfterFailure() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("consistency_a");
        String userB = nextUserName("consistency_b");
        ensureUserExists(userA);
        ensureUserExists(userB);
        setUserMaxConnections(userB, 1);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext ctx1 = createConnectContextForUser(userA);
        ConnectContext ctx2 = createConnectContextForUser(userB);

        // Register both connections
        Assertions.assertTrue(scheduler.registerConnection(ctx1).first);
        Assertions.assertTrue(scheduler.registerConnection(ctx2).first);
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA));
        Assertions.assertEquals(1, getUserConnCount(scheduler, userB));

        // Try to change ctx1 from userA to userB (should fail due to userB limit)
        ctx1.setQualifiedUser(userB);
        ctx1.setCurrentUserIdentity(new UserIdentity(userB, "%"));
        Pair<Boolean, String> changeResult = scheduler.onUserChanged(ctx1, userA, userB);
        
        Assertions.assertFalse(changeResult.first);
        Assertions.assertNotNull(changeResult.second);
        Assertions.assertTrue(changeResult.second.contains("Reach user-level"));

        // Verify state consistency after failure
        // The onUserChanged method checks the limit before incrementing the counter
        // So userB counter should remain 1, and the change should be considered failed
        Assertions.assertEquals(1, getUserConnCount(scheduler, userA)); // Should remain unchanged
        Assertions.assertEquals(1, getUserConnCount(scheduler, userB)); // Should remain unchanged (limit check before increment)
        Assertions.assertEquals(2, totalTrackedConnections(scheduler)); // Both connections still tracked
        Assertions.assertEquals(2, scheduler.getCurrentConnectionMap().size());

        // Verify that the context state needs to be manually reverted by caller
        // (This is the responsibility of MysqlProto.changeUser)
        Assertions.assertEquals(userB, ctx1.getQualifiedUser()); // Context still has new user
        Assertions.assertEquals(userB, ctx1.getCurrentUserIdentity().getUser());

        scheduler.unregisterConnection(ctx1);
        scheduler.unregisterConnection(ctx2);
    }

    // Expected behavior from issue 83622 / PR 85420 review: onUserChanged must verify that the exact
    // ConnectContext instance is still registered in connectionMap before incrementing the new user's
    // counter, including when the connection ID has since been reused by another session.
    @Test
    public void testOnUserChangedSkipsUnregisteredConnectionAndReusedId() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("unreg_a");
        String userB = nextUserName("unreg_b");
        String userC = nextUserName("unreg_c");
        ensureUserExists(userA);
        ensureUserExists(userB);
        ensureUserExists(userC);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext staleCtx = createConnectContextForUser(userA);
        int reusedConnId = staleCtx.getConnectionId();
        Assertions.assertTrue(scheduler.registerConnection(staleCtx).first);
        scheduler.unregisterConnection(staleCtx);
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty());

        Pair<Boolean, String> changeAfterUnregister = scheduler.onUserChanged(staleCtx, userA, userB);
        Assertions.assertFalse(changeAfterUnregister.first);
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty(),
                "unregistered connection leaked count: " + scheduler.getUserConnectionMap());
        Assertions.assertEquals(0, totalTrackedConnections(scheduler));

        Pair<Boolean, String> sameUserAfterUnregister = scheduler.onUserChanged(staleCtx, userA, userA);
        Assertions.assertFalse(sameUserAfterUnregister.first);
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty());

        // Reuse the same connection ID for a new live session and verify staleCtx cannot touch it.
        ConnectContext replacementCtx = createConnectContextForUser(userC);
        replacementCtx.setConnectionId(reusedConnId);
        Assertions.assertTrue(scheduler.registerConnection(replacementCtx).first);
        try {
            Pair<Boolean, String> staleChange = scheduler.onUserChanged(staleCtx, userA, userB);
            Assertions.assertFalse(staleChange.first);
            Assertions.assertSame(replacementCtx, scheduler.getContext(reusedConnId));
            Assertions.assertEquals(1, getUserConnCount(scheduler, userC));
            Assertions.assertEquals(0, getUserConnCount(scheduler, userB));
            Assertions.assertEquals(1, totalTrackedConnections(scheduler));
        } finally {
            scheduler.unregisterConnection(replacementCtx);
        }
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty());
    }

    // Expected behavior from issue 83622 / PR 85420 review: if ctx.setQualifiedUser(userB) runs before
    // onUserChanged() and the connection unregisters in that window, unregisterConnection must decrement
    // userA (the key it originally counted) rather than stealing a count from an active userB session.
    @Test
    public void testUnregisterAfterQualifiedUserRewrittenBeforeOnUserChanged() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("rewrite_a");
        String userB = nextUserName("rewrite_b");
        ensureUserExists(userA);
        ensureUserExists(userB);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext existingB = createConnectContextForUser(userB);
        ConnectContext ctx = createConnectContextForUser(userA);
        Assertions.assertTrue(scheduler.registerConnection(existingB).first);
        Assertions.assertTrue(scheduler.registerConnection(ctx).first);

        try {
            ctx.setQualifiedUser(userB);
            ctx.setCurrentUserIdentity(new UserIdentity(userB, "%"));
            scheduler.unregisterConnection(ctx);

            Assertions.assertEquals(0, getUserConnCount(scheduler, userA));
            Assertions.assertNull(scheduler.getUserConnectionMap().get(userA));
            Assertions.assertEquals(1, getUserConnCount(scheduler, userB));
            Assertions.assertEquals(1, totalTrackedConnections(scheduler));

            Pair<Boolean, String> lateChange = scheduler.onUserChanged(ctx, userA, userB);
            Assertions.assertFalse(lateChange.first);
            Assertions.assertEquals(0, getUserConnCount(scheduler, userA));
            Assertions.assertEquals(1, getUserConnCount(scheduler, userB));
            Assertions.assertEquals(1, totalTrackedConnections(scheduler));
        } finally {
            scheduler.unregisterConnection(existingB);
        }
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty());
    }

    // Expected behavior from issue 83622 / PR 85420 review: racing onUserChanged() against
    // unregisterConnection() after ctx.setQualifiedUser(userB) must always preserve exact per-user counts
    // with neither leaked increments nor over-decrements on a live sibling session.
    @Test
    public void testConcurrentOnUserChangedAndUnregisterNeverLeaks() throws Exception {
        ExecuteEnv.setup();
        String userA = nextUserName("race_a");
        String userB = nextUserName("race_b");
        ensureUserExists(userA);
        ensureUserExists(userB);

        ConnectScheduler scheduler = new ConnectScheduler(100);
        ConnectContext existingB = createConnectContextForUser(userB);
        Assertions.assertTrue(scheduler.registerConnection(existingB).first);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 100; i++) {
                ConnectContext ctx = createConnectContextForUser(userA);
                Assertions.assertTrue(scheduler.registerConnection(ctx).first);
                ctx.setQualifiedUser(userB);
                ctx.setCurrentUserIdentity(new UserIdentity(userB, "%"));

                CyclicBarrier barrier = new CyclicBarrier(2);
                Future<Pair<Boolean, String>> changeFuture = executor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return scheduler.onUserChanged(ctx, userA, userB);
                });
                Future<?> unregisterFuture = executor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    scheduler.unregisterConnection(ctx);
                    return null;
                });

                changeFuture.get(10, TimeUnit.SECONDS);
                unregisterFuture.get(10, TimeUnit.SECONDS);

                Assertions.assertEquals(1, scheduler.getCurrentConnectionMap().size());
                Assertions.assertNull(scheduler.getUserConnectionMap().get(userA),
                        "iteration " + i + " leaked old user count: " + scheduler.getUserConnectionMap());
                Assertions.assertEquals(1, getUserConnCount(scheduler, userB),
                        "iteration " + i + " corrupted new user count: " + scheduler.getUserConnectionMap());
                Assertions.assertEquals(1, totalTrackedConnections(scheduler));
            }
        } finally {
            scheduler.unregisterConnection(existingB);
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }

        Assertions.assertEquals(0, scheduler.getCurrentConnectionMap().size());
        Assertions.assertTrue(scheduler.getUserConnectionMap().isEmpty());
    }
}
