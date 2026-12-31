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

package com.starrocks.authentication;

import com.starrocks.authorization.AuthorizationMgr;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.mysql.MysqlPassword;
import com.starrocks.mysql.MysqlProto;
import com.starrocks.persist.AlterUserInfo;
import com.starrocks.persist.CreateUserInfo;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockReaderV2;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DDLStmtExecutor;
import com.starrocks.qe.SetDefaultRoleExecutor;
import com.starrocks.server.CatalogMgr;
import com.starrocks.sql.ast.AlterUserStmt;
import com.starrocks.sql.ast.CreateCatalogStmt;
import com.starrocks.sql.ast.CreateRoleStmt;
import com.starrocks.sql.ast.CreateUserStmt;
import com.starrocks.sql.ast.DropUserStmt;
import com.starrocks.sql.ast.GrantRoleStmt;
import com.starrocks.sql.ast.SetDefaultRoleStmt;
import com.starrocks.sql.ast.SetUserPropertyStmt;
import com.starrocks.sql.ast.SetUserPropertyVar;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorFunctions;
import com.starrocks.utframe.UtFrameUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class AuthenticationManagerTest {
    static ConnectContext ctx;

    @BeforeAll
    public static void setUp() throws Exception {
        UtFrameUtils.setUpForPersistTest();
        ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
    }

    @AfterAll
    public static void teardown() throws Exception {
        UtFrameUtils.tearDownForPersisTest();
    }

    private List<Pair<String, String>> buildPropertyPairs(SetUserPropertyStmt stmt) {
        List<Pair<String, String>> properties = new ArrayList<>();
        for (SetUserPropertyVar property : stmt.getPropertyList()) {
            properties.add(Pair.create(property.getPropertyKey(), property.getPropertyValue()));
        }
        return properties;
    }

    @Test
    public void testInitDefault() throws Exception {
        AuthenticationMgr manager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        Assertions.assertTrue(manager.doesUserExist(UserIdentity.ROOT));
        Assertions.assertFalse(manager.doesUserExist(UserIdentity.createAnalyzedUserIdentWithIp("fake", "%")));
        Assertions.assertEquals(new UserProperty().getMaxConn(), manager.getMaxConn(AuthenticationMgr.ROOT_USER));
    }

    @Test
    public void testCreateUserPersist() throws Exception {
        UserIdentity testUser = UserIdentity.createAnalyzedUserIdentWithIp("test", "%");
        UserIdentity testUserWithIp = UserIdentity.createAnalyzedUserIdentWithIp("test", "10.1.1.1");
        byte[] seed = "petals on a wet black bough".getBytes(StandardCharsets.UTF_8);
        byte[] scramble = MysqlPassword.scramble(seed, "abc");
        ctx.setAuthDataSalt(seed);

        AuthenticationMgr masterManager = new AuthenticationMgr();
        Assertions.assertThrows(AuthenticationException.class, () ->
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials(testUserWithIp.getUser(), scramble, null, testUserWithIp.getHost())));
        Assertions.assertFalse(masterManager.doesUserExist(testUser));
        Assertions.assertFalse(masterManager.doesUserExist(testUserWithIp));
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage emptyImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(emptyImage.getImageWriter());

        // master create test@%; no password
        String sql = "create user test";
        CreateUserStmt stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.createUser(stmt);
        Assertions.assertTrue(masterManager.doesUserExist(testUser));
        Assertions.assertFalse(masterManager.doesUserExist(testUserWithIp));
        UserIdentity user = masterManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.1").getKey();
        Assertions.assertEquals(user, testUser);

        // create twice fail
        masterManager.createUser(stmt);

        // master create test@10.1.1.1
        sql = "create user 'test'@'10.1.1.1' identified by 'abc'";
        stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.createUser(stmt);
        Assertions.assertTrue(masterManager.doesUserExist(testUser));
        Assertions.assertTrue(masterManager.doesUserExist(testUserWithIp));
        user = masterManager.getBestMatchedUserIdentity(testUser.getUser(), testUserWithIp.getHost()).getKey();
        Assertions.assertEquals(user, testUserWithIp);

        // make final snapshot
        UtFrameUtils.PseudoImage finalImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(finalImage.getImageWriter());

        // login from 10.1.1.2 with password will fail
        Map.Entry<UserIdentity, UserAuthenticationInfo> entry =
                masterManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.2");
        PlainPasswordAuthenticationProvider provider = new PlainPasswordAuthenticationProvider(entry.getValue().getPassword());
        Assertions.assertThrows(AuthenticationException.class, () ->
                provider.authenticate(ctx.getAccessControlContext(), entry.getKey(),
                        AuthCredentials.ofNativeScramble(entry.getKey().getUser(), scramble, null)));

        // start to replay
        AuthenticationMgr followerManager = new AuthenticationMgr();
        followerManager.loadV2(emptyImage.getMetaBlockReader());

        Assertions.assertFalse(followerManager.doesUserExist(testUser));
        Assertions.assertFalse(followerManager.doesUserExist(testUserWithIp));

        // replay create test@%; no password
        CreateUserInfo info = (CreateUserInfo)
                UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_CREATE_USER_V2);
        followerManager.replayCreateUser(
                info.getUserIdentity(),
                info.getAuthenticationInfo(),
                info.getUserProperty(),
                info.getUserPrivilegeCollection(),
                info.getPluginId(),
                info.getPluginVersion());
        Assertions.assertTrue(followerManager.doesUserExist(testUser));
        Assertions.assertFalse(followerManager.doesUserExist(testUserWithIp));

        Map.Entry<UserIdentity, UserAuthenticationInfo> bestUser =
                followerManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.1");
        Assertions.assertEquals(bestUser.getKey(), testUser);

        // replay create test@10.1.1.1
        info = (CreateUserInfo) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_CREATE_USER_V2);
        followerManager.replayCreateUser(
                info.getUserIdentity(),
                info.getAuthenticationInfo(),
                info.getUserProperty(),
                info.getUserPrivilegeCollection(),
                info.getPluginId(),
                info.getPluginVersion());
        Assertions.assertTrue(followerManager.doesUserExist(testUser));
        Assertions.assertTrue(followerManager.doesUserExist(testUserWithIp));
        bestUser = followerManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.1");
        Assertions.assertEquals(bestUser.getKey(), testUserWithIp);

        // login from 10.1.1.2 with password will fail
        Map.Entry<UserIdentity, UserAuthenticationInfo> entry1 =
                followerManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.2");
        Assertions.assertThrows(AuthenticationException.class, () ->
                provider.authenticate(ctx.getAccessControlContext(), entry1.getKey(),
                        AuthCredentials.ofNativeScramble(entry1.getKey().getUser(), scramble, null)));

        // purely loaded from image
        AuthenticationMgr imageManager = new AuthenticationMgr();
        imageManager.loadV2(finalImage.getMetaBlockReader());

        Assertions.assertTrue(imageManager.doesUserExist(testUser));
        Assertions.assertTrue(imageManager.doesUserExist(testUserWithIp));
        bestUser = followerManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.1");
        Assertions.assertEquals(bestUser.getKey(), testUserWithIp);
        Map.Entry<UserIdentity, UserAuthenticationInfo> entry2 =
                followerManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.2");
        Assertions.assertThrows(AuthenticationException.class, () ->
                provider.authenticate(ctx.getAccessControlContext(), entry2.getKey(),
                        AuthCredentials.ofNativeScramble(entry2.getKey().getUser(), scramble, null)));
    }

    @Test
    public void testCreateUserWithDefaultRole() throws Exception {
        AuthenticationMgr masterManager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        AuthorizationMgr authorizationManager = ctx.getGlobalStateMgr().getAuthorizationMgr();

        String sql = "create role test_r1";
        CreateRoleStmt createStmt =
                (CreateRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        authorizationManager.createRole(createStmt);

        sql = "create role test_r2";
        createStmt = (CreateRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        authorizationManager.createRole(createStmt);

        sql = "create role test_r3";
        createStmt = (CreateRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        authorizationManager.createRole(createStmt);

        sql = "create user test2 default role test_r1";
        CreateUserStmt stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.createUser(stmt);
        Set<Long> s = authorizationManager.getDefaultRoleIdsByUser(
                UserIdentity.createAnalyzedUserIdentWithIp("test2", "%"));
        Long roleId = authorizationManager.getRoleIdByNameAllowNull("test_r1");
        Assertions.assertEquals(1, s.size());
        Assertions.assertTrue(s.contains(roleId));

        sql = "create user test_u3 default role test_r1, test_r2";
        stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.createUser(stmt);
        s = authorizationManager.getDefaultRoleIdsByUser(
                UserIdentity.createAnalyzedUserIdentWithIp("test_u3", "%"));
        Assertions.assertEquals(2, s.size());

        roleId = authorizationManager.getRoleIdByNameAllowNull("test_r1");
        Assertions.assertTrue(s.contains(roleId));
        roleId = authorizationManager.getRoleIdByNameAllowNull("test_r2");
        Assertions.assertTrue(s.contains(roleId));

        sql = "alter user test_u3 default role test_r1";
        SetDefaultRoleStmt setDefaultRoleStmt = (SetDefaultRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        SetDefaultRoleExecutor.execute(setDefaultRoleStmt, ctx);
        s = authorizationManager.getDefaultRoleIdsByUser(
                UserIdentity.createAnalyzedUserIdentWithIp("test_u3", "%"));
        Assertions.assertEquals(1, s.size());
        roleId = authorizationManager.getRoleIdByNameAllowNull("test_r1");
        Assertions.assertTrue(s.contains(roleId));

        sql = "alter user test_u3 default role test_r1, test_r2";
        setDefaultRoleStmt = (SetDefaultRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        SetDefaultRoleExecutor.execute(setDefaultRoleStmt, ctx);
        s = authorizationManager.getDefaultRoleIdsByUser(
                UserIdentity.createAnalyzedUserIdentWithIp("test_u3", "%"));
        Assertions.assertEquals(2, s.size());

        sql = "alter user test_u3 default role test_r3";
        try {
            setDefaultRoleStmt = (SetDefaultRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
            SetDefaultRoleExecutor.execute(setDefaultRoleStmt, ctx);
            Assertions.fail();
        } catch (AnalysisException e) {
            Assertions.assertEquals("Getting analyzing error. Detail message: Role test_r3 is not granted to 'test_u3'@'%'.",
                    e.getMessage());
        }

        sql = "alter user test_u3 default role NONE";
        setDefaultRoleStmt = (SetDefaultRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        SetDefaultRoleExecutor.execute(setDefaultRoleStmt, ctx);
        s = authorizationManager.getDefaultRoleIdsByUser(
                UserIdentity.createAnalyzedUserIdentWithIp("test_u3", "%"));
        Assertions.assertEquals(0, s.size());

        sql = "alter user test_u3 default role ALL";
        setDefaultRoleStmt = (SetDefaultRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        SetDefaultRoleExecutor.execute(setDefaultRoleStmt, ctx);
        s = authorizationManager.getDefaultRoleIdsByUser(
                UserIdentity.createAnalyzedUserIdentWithIp("test_u3", "%"));
        Assertions.assertEquals(2, s.size());
    }

    @Test
    public void testCreateUserPersistWithProperties() throws Exception {
        AuthenticationMgr masterManager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        String user = "user123";

        // 1. create empty image
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage emptyImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(emptyImage.getImageWriter());

        // 2. create user with properties
        String sql = "create user user123 properties (\"session.tx_visible_wait_timeout\" = \"100\", " +
                "\"session.metadata_collect_query_timeout\" = \"200\")";
        CreateUserStmt stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.createUser(stmt);
        UserProperty userProperty = masterManager.getUserProperty(user);
        Assertions.assertEquals(2, userProperty.getSessionVariables().size());
        Assertions.assertEquals("100", userProperty.getSessionVariables().get("tx_visible_wait_timeout"));
        Assertions.assertEquals("200", userProperty.getSessionVariables().get("metadata_collect_query_timeout"));

        // 2.1. create user with default catalog or database, we expect it will be failed
        sql = "create user user2 properties (\"default_session_catalog\" = \"my_catalog\")";
        stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        try {
            masterManager.createUser(stmt);
            Assertions.assertEquals(1, 2);
        } catch (Exception e) {
        }

        // 3. save final image
        UtFrameUtils.PseudoImage finalImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(finalImage.getImageWriter());

        // 4 verify replay...

        // 4.1 load empty image
        AuthenticationMgr followerManager = new AuthenticationMgr();
        SRMetaBlockReader srMetaBlockReader = new SRMetaBlockReaderV2(emptyImage.getJsonReader());
        followerManager.loadV2(srMetaBlockReader);

        // 4.2 replay update user property
        CreateUserInfo createUserInfo = (CreateUserInfo)
                UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_CREATE_USER_V2);
        followerManager.replayCreateUser(
                createUserInfo.getUserIdentity(),
                createUserInfo.getAuthenticationInfo(),
                createUserInfo.getUserProperty(),
                createUserInfo.getUserPrivilegeCollection(),
                createUserInfo.getPluginId(),
                createUserInfo.getPluginVersion());
        userProperty = followerManager.getUserProperty(user);
        Assertions.assertEquals(2, userProperty.getSessionVariables().size());
        Assertions.assertEquals("100", userProperty.getSessionVariables().get("tx_visible_wait_timeout"));
        Assertions.assertEquals("200", userProperty.getSessionVariables().get("metadata_collect_query_timeout"));

        // 4.3 verify final image
        AuthenticationMgr finalManager = new AuthenticationMgr();
        srMetaBlockReader = new SRMetaBlockReaderV2(finalImage.getJsonReader());
        finalManager.loadV2(srMetaBlockReader);
        userProperty = finalManager.getUserProperty(user);
        Assertions.assertEquals(2, userProperty.getSessionVariables().size());
        Assertions.assertEquals("100", userProperty.getSessionVariables().get("tx_visible_wait_timeout"));
        Assertions.assertEquals("200", userProperty.getSessionVariables().get("metadata_collect_query_timeout"));
    }

    @Test
    public void testDropAlterUser() throws Exception {
        UserIdentity testUser = UserIdentity.createAnalyzedUserIdentWithIp("test", "%");
        UserIdentity testUserWithIp = UserIdentity.createAnalyzedUserIdentWithIp("test", "10.1.1.1");
        byte[] seed = "petals on a wet black bough".getBytes(StandardCharsets.UTF_8);
        byte[] scramble = MysqlPassword.scramble(seed, "abc");
        ctx.setAuthDataSalt(seed);

        AuthenticationMgr manager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        Assertions.assertThrows(AuthenticationException.class, () -> AuthenticationHandler.authenticate(ctx,
                MysqlProto.handshakeCredentials(testUser.getUser(), scramble, null, testUser.getHost())));
        Assertions.assertFalse(manager.doesUserExist(testUser));
        Assertions.assertFalse(manager.doesUserExist(testUserWithIp));

        String sql = "create user test;";
        StatementBase stmt = UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        DDLStmtExecutor.execute(stmt, ctx);
        Assertions.assertTrue(manager.doesUserExist(testUser));
        sql = "create user 'test'@'10.1.1.1' identified by 'abc'";
        stmt = UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        DDLStmtExecutor.execute(stmt, ctx);
        Assertions.assertThrows(AuthenticationException.class, () -> AuthenticationHandler.authenticate(ctx,
                MysqlProto.handshakeCredentials(testUser.getUser(), scramble, null, testUser.getHost())));
        Assertions.assertTrue(manager.doesUserExist(testUserWithIp));

        sql = "alter user test identified by 'abc'";
        stmt = UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        DDLStmtExecutor.execute(stmt, ctx);
        Assertions.assertEquals(testUser,
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials(testUser.getUser(), scramble, null, testUser.getHost())));
        Assertions.assertTrue(manager.doesUserExist(testUser));

        StatementBase dropStmt = UtFrameUtils.parseStmtWithNewParser("drop user test", ctx);
        DDLStmtExecutor.execute(dropStmt, ctx);
        Assertions.assertThrows(AuthenticationException.class, () -> AuthenticationHandler.authenticate(ctx,
                MysqlProto.handshakeCredentials(testUser.getUser(), scramble, null, testUser.getHost())));
        Assertions.assertFalse(manager.doesUserExist(testUser));

        // can drop twice
        DDLStmtExecutor.execute(dropStmt, ctx);

        // can alter twice
        DDLStmtExecutor.execute(stmt, ctx);

        // still has max connection
        Assertions.assertNotEquals(0, manager.getMaxConn("test"));

        sql = "drop user 'test'@'10.1.1.1' ";
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(sql, ctx), ctx);
        DDLStmtExecutor.execute(dropStmt, ctx);
        Assertions.assertFalse(manager.doesUserExist(testUserWithIp));

        Assertions.assertEquals(AuthenticationMgr.DEFAULT_MAX_CONNECTION_FOR_EXTERNAL_USER, manager.getMaxConn("test"));
    }

    @Test
    public void testAlterPersistWithProperties() throws Exception {
        AuthenticationMgr masterManager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        CatalogMgr catalogMgr = ctx.getGlobalStateMgr().getCatalogMgr();

        // 1. create empty image
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage emptyImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(emptyImage.getImageWriter());

        // create two catalogs
        String catalogName = "catalog";
        String createExternalCatalog = "CREATE EXTERNAL CATALOG catalog " + "PROPERTIES( " + "   \"type\"=\"hive\", " +
                "   \"hive.metastore.uris\"=\"thrift://xx.xx.xx.xx:9083\" " + ");";
        CreateCatalogStmt createCatalogStmt = (CreateCatalogStmt) UtFrameUtils.parseStmtWithNewParser(createExternalCatalog, ctx);
        catalogMgr.createCatalog(createCatalogStmt);

        String newCatalogName = "new_catalog";
        createExternalCatalog = "CREATE EXTERNAL CATALOG new_catalog " + "PROPERTIES( " + "   \"type\"=\"hive\", " +
                "   \"hive.metastore.uris\"=\"thrift://xx.xx.xx.xx:9083\" " + ");";
        createCatalogStmt = (CreateCatalogStmt) UtFrameUtils.parseStmtWithNewParser(createExternalCatalog, ctx);
        catalogMgr.createCatalog(createCatalogStmt);

        // 2. create user with properties
        String sql = "create user user1 default role root properties (\"max_user_connections\" = \"100\", " +
                "\"session.metadata_collect_query_timeout\" = \"100\", \"session.catalog\" = \"catalog\")";
        CreateUserStmt createUserStmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.createUser(createUserStmt);
        UserProperty userProperty = masterManager.getUserProperty("user1");
        Assertions.assertEquals(1, userProperty.getSessionVariables().size());
        Assertions.assertEquals(100, userProperty.getMaxConn());
        Assertions.assertEquals("100", userProperty.getSessionVariables().get("metadata_collect_query_timeout"));
        Assertions.assertEquals(catalogName, userProperty.getCatalog());

        // 3. alter user with properties
        sql = "alter user user1 set properties (\"max_user_connections\" = \"200\", \"catalog\" = \"new_catalog\")";
        SetUserPropertyStmt setUserPropertyStmt = (SetUserPropertyStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.updateUserProperty(setUserPropertyStmt.getUser(), buildPropertyPairs(setUserPropertyStmt));
        Assertions.assertEquals(1, userProperty.getSessionVariables().size());
        Assertions.assertEquals(200, userProperty.getMaxConn());
        Assertions.assertEquals(newCatalogName, userProperty.getCatalog());
        Assertions.assertTrue(userProperty.getSessionVariables().get("metadata_collect_query_timeout").equals("100"));

        // 4. save final image
        UtFrameUtils.PseudoImage finalImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(finalImage.getImageWriter());

        // 5 verify replay...

        // 5.1 load empty image
        AuthenticationMgr followerManager = new AuthenticationMgr();
        SRMetaBlockReader srMetaBlockReader = new SRMetaBlockReaderV2(emptyImage.getJsonReader());
        followerManager.loadV2(srMetaBlockReader);

        // 5.2 replay create user
        CreateUserInfo createUserInfo = (CreateUserInfo)
                UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_CREATE_USER_V2);
        followerManager.replayCreateUser(
                createUserInfo.getUserIdentity(),
                createUserInfo.getAuthenticationInfo(),
                createUserInfo.getUserProperty(),
                createUserInfo.getUserPrivilegeCollection(),
                createUserInfo.getPluginId(),
                createUserInfo.getPluginVersion());
        userProperty = followerManager.getUserProperty("user1");
        Assertions.assertEquals(1, userProperty.getSessionVariables().size());
        Assertions.assertEquals(100, userProperty.getMaxConn());
        Assertions.assertEquals("100", userProperty.getSessionVariables().get("metadata_collect_query_timeout"));
        Assertions.assertEquals(catalogName, userProperty.getCatalog());

        // 5.2 replay alter user
        UserPropertyInfo propertyInfo =
                (UserPropertyInfo) UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_UPDATE_USER_PROP_V3);
        followerManager.replayUpdateUserProperty(propertyInfo);
        userProperty = followerManager.getUserProperty("user1");
        Assertions.assertEquals(1, userProperty.getSessionVariables().size());
        Assertions.assertEquals(200, userProperty.getMaxConn());
        Assertions.assertEquals("100", userProperty.getSessionVariables().get("metadata_collect_query_timeout"));
        Assertions.assertEquals(newCatalogName, userProperty.getCatalog());

        // 4.3 verify final image
        AuthenticationMgr finalManager = new AuthenticationMgr();
        srMetaBlockReader = new SRMetaBlockReaderV2(finalImage.getJsonReader());
        finalManager.loadV2(srMetaBlockReader);
        userProperty = finalManager.getUserProperty("user1");
        Assertions.assertEquals(1, userProperty.getSessionVariables().size());
        Assertions.assertEquals(200, userProperty.getMaxConn());
        Assertions.assertEquals("100", userProperty.getSessionVariables().get("metadata_collect_query_timeout"));
        Assertions.assertEquals(newCatalogName, userProperty.getCatalog());
    }

    @Test
    public void testDropAlterPersist() throws Exception {
        UserIdentity testUser = UserIdentity.createAnalyzedUserIdentWithIp("test", "%");
        byte[] seed = "petals on a wet black bough".getBytes(StandardCharsets.UTF_8);
        byte[] scramble = MysqlPassword.scramble(seed, "abc");

        AuthenticationMgr masterManager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        Assertions.assertFalse(masterManager.doesUserExist(testUser));
        Assertions.assertTrue(masterManager.doesUserExist(UserIdentity.ROOT));
        ctx.setAuthDataSalt(seed);

        // 1. create empty image
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage emptyImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(emptyImage.getImageWriter());

        // 2. create user
        String sql = "create user test";
        CreateUserStmt createStmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.createUser(createStmt);
        Assertions.assertTrue(masterManager.doesUserExist(testUser));
        Assertions.assertEquals(testUser, AuthenticationHandler.authenticate(ctx,
                MysqlProto.handshakeCredentials(testUser.getUser(), new byte[0], null, "10.1.1.1")));

        // 3. alter user
        sql = "alter user test identified by 'abc'";
        AlterUserStmt alterUserStmt = (AlterUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        UserIdentity userIdentity = new UserIdentity(alterUserStmt.getUser().getUser(), alterUserStmt.getUser().getHost());
        masterManager.alterUser(userIdentity, new UserAuthenticationInfo(alterUserStmt.getUser(),
                alterUserStmt.getAuthOption()), null);
        Assertions.assertEquals(testUser, AuthenticationHandler.authenticate(ctx,
                MysqlProto.handshakeCredentials(testUser.getUser(), scramble, null, "10.1.1.1")));

        // 3.1 update user property
        sql = "set property for 'test' 'max_user_connections' = '555'";
        SetUserPropertyStmt setUserPropertyStmt = (SetUserPropertyStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.updateUserProperty("test", buildPropertyPairs(setUserPropertyStmt));
        Assertions.assertEquals(555, masterManager.getMaxConn("test"));

        // 4. save image after alter
        UtFrameUtils.PseudoImage alterImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(alterImage.getImageWriter());

        // 5. drop user
        sql = "drop user test";
        DropUserStmt dropStmt = (DropUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.dropUser(dropStmt);
        Assertions.assertFalse(masterManager.doesUserExist(testUser));

        // 6. save final image
        UtFrameUtils.PseudoImage finalImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(finalImage.getImageWriter());

        // 7. verify replay...
        AuthenticationMgr followerManager = new AuthenticationMgr();
        followerManager.loadV2(emptyImage.getMetaBlockReader());

        Assertions.assertFalse(followerManager.doesUserExist(testUser));
        // 7.1 replay create user
        CreateUserInfo createInfo = (CreateUserInfo)
                UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_CREATE_USER_V2);
        followerManager.replayCreateUser(
                createInfo.getUserIdentity(), createInfo.getAuthenticationInfo(), createInfo.getUserProperty(),
                createInfo.getUserPrivilegeCollection(), createInfo.getPluginId(), createInfo.getPluginVersion());
        Assertions.assertTrue(followerManager.doesUserExist(testUser));

        Assertions.assertEquals(testUser, followerManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.1").getKey());
        // 7.2 replay alter user
        AlterUserInfo alterInfo = (AlterUserInfo)
                UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_ALTER_USER_V2);
        followerManager.replayAlterUser(alterInfo.getUserIdentity(), alterInfo.getAuthenticationInfo(), null);
        Assertions.assertEquals(testUser, followerManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.1").getKey());
        // 7.2.1 replay update user property
        UserPropertyInfo userPropertyInfo = (UserPropertyInfo)
                UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_UPDATE_USER_PROP_V3);
        followerManager.replayUpdateUserProperty(userPropertyInfo);
        Assertions.assertEquals(555, followerManager.getMaxConn("test"));
        // 7.3 replay drop user
        UserIdentity dropInfo = (UserIdentity)
                UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_DROP_USER_V3);
        followerManager.replayDropUser(dropInfo);
        Assertions.assertFalse(followerManager.doesUserExist(testUser));
        Assertions.assertTrue(followerManager.doesUserExist(UserIdentity.ROOT));

        // 8. verify alter image
        AuthenticationMgr alterManager = new AuthenticationMgr();
        alterManager.loadV2(alterImage.getMetaBlockReader());

        Assertions.assertTrue(alterManager.doesUserExist(testUser));
        Assertions.assertEquals(testUser, alterManager.getBestMatchedUserIdentity(testUser.getUser(), "10.1.1.1").getKey());
        Assertions.assertTrue(alterManager.doesUserExist(UserIdentity.ROOT));

        // 9. verify final image
        AuthenticationMgr finalManager = new AuthenticationMgr();
        finalManager.loadV2(finalImage.getMetaBlockReader());
        Assertions.assertFalse(finalManager.doesUserExist(testUser));
        Assertions.assertTrue(finalManager.doesUserExist(UserIdentity.ROOT));
    }

    @Test
    public void testUserWithHost() throws Exception {
        UserIdentity testUserWithHost = UserIdentity.createAnalyzedUserIdentWithDomain("user_with_host", "host01");
        byte[] seed = "petals on a wet black bough".getBytes(StandardCharsets.UTF_8);
        byte[] scramble = MysqlPassword.scramble(seed, "abc");
        AuthenticationMgr manager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        Assertions.assertFalse(manager.doesUserExist(testUserWithHost));
        ctx.setAuthDataSalt(seed);

        // create a user with host name
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(
                "create user user_with_host@['host01'] identified by 'abc'", ctx), ctx);
        Assertions.assertTrue(manager.doesUserExist(testUserWithHost));
        Assertions.assertEquals(new HashSet<String>(Arrays.asList("host01")), manager.getAllHostnames());
        Assertions.assertThrows(AuthenticationException.class, () ->
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.1")));

        // update host -> ip list
        Map<String, Set<String>> hostToIpList = new HashMap<>();
        hostToIpList.put("host01", new HashSet<>(Arrays.asList("10.1.1.2")));
        manager.setHostnameToIpSet(hostToIpList);

        // check login
        Assertions.assertThrows(AuthenticationException.class, () ->
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.1")));
        Assertions.assertEquals(testUserWithHost,
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.2")));
        Assertions.assertThrows(AuthenticationException.class, () ->
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.3")));

        // update host -> ip list
        hostToIpList = new HashMap<>();
        hostToIpList.put("host01", new HashSet<>(Arrays.asList("10.1.1.1", "10.1.1.2")));
        hostToIpList.put("host02", new HashSet<>(Arrays.asList("10.1.1.1")));
        manager.setHostnameToIpSet(hostToIpList);

        // check login
        Assertions.assertEquals(testUserWithHost,
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.1")));
        Assertions.assertEquals(testUserWithHost,
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.2")));
        Assertions.assertThrows(AuthenticationException.class, () ->
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.3")));

        // create a user with ip
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(
                "create user user_with_host@'10.1.1.1' identified by 'abc'", ctx), ctx);
        UserIdentity testUserWithIp = UserIdentity.createAnalyzedUserIdentWithIp("user_with_host", "10.1.1.1");
        Assertions.assertTrue(manager.doesUserExist(testUserWithHost));
        Assertions.assertTrue(manager.doesUserExist(testUserWithIp));

        // login matches ip
        Assertions.assertEquals(testUserWithIp,
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.1")));

        // create a user with %
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(
                "create user user_with_host@'%' identified by 'def'", ctx), ctx);
        UserIdentity testUserWithAll = UserIdentity.createAnalyzedUserIdentWithIp("user_with_host", "%");
        byte[] scramble2 = MysqlPassword.scramble(seed, "def");
        Assertions.assertTrue(manager.doesUserExist(testUserWithHost));
        Assertions.assertTrue(manager.doesUserExist(testUserWithIp));
        Assertions.assertTrue(manager.doesUserExist(testUserWithAll));

        Assertions.assertThrows(AuthenticationException.class, () ->
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble2, null, "10.1.1.1")));
        Assertions.assertThrows(AuthenticationException.class, () ->
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble2, null, "10.1.1.2")));

        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(
                "alter user user_with_host@'%' identified by 'abc'", ctx), ctx);
        Assertions.assertEquals(testUserWithIp,
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.1")));
        Assertions.assertEquals(testUserWithHost,
                AuthenticationHandler.authenticate(ctx,
                        MysqlProto.handshakeCredentials("user_with_host", scramble, null, "10.1.1.2")));
    }

    @Test
    public void testSortUserIdentity() throws Exception {
        AuthenticationMgr manager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(
                "create user sort_user@['host01'] identified by 'abc'", ctx), ctx);
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(
                "create user sort_user@'10.1.1.2' identified by 'abc'", ctx), ctx);
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(
                "create user sort_user@'10.1.1.1' identified by 'abc'", ctx), ctx);
        DDLStmtExecutor.execute(UtFrameUtils.parseStmtWithNewParser(
                "create user sort_user@'%' identified by 'abc'", ctx), ctx);
        List<String> l = new ArrayList<>();
        Iterator<Map.Entry<UserIdentity, UserAuthenticationInfo>> it = manager.userToAuthenticationInfo.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<UserIdentity, UserAuthenticationInfo> entry = it.next();
            UserIdentity userIdentity = entry.getKey();
            if (userIdentity.getUser().equals("sort_user")) {
                l.add(userIdentity.toString());
            }
        }
        Assertions.assertEquals(Arrays.asList(
                "'sort_user'@'10.1.1.1'", "'sort_user'@'10.1.1.2'", "'sort_user'@['host01']", "'sort_user'@'%'"), l);
    }

    private static void checkMostSpecificHost(AuthenticationMgr manager) {
        Map<String, String> remoteToHost = Map.of(
                "10.1.1.1", "10.1.1.1",
                "10.1.1.2", "10.1.1._",
                "10.1.1.20", "10.1.1.%",
                "10.1.2.1", "10.1.%",
                "10.2.1.9", "10.%.9",
                "10.2.1.1", "10.%",
                "11.1.1.1", "%");
        remoteToHost.forEach((remote, host) -> Assertions.assertEquals(new UserIdentity("spec", host),
                manager.getBestMatchedUserIdentity("spec", remote).getKey(), remote));
    }

    @Test
    public void testMostSpecificHostFirst() throws Exception {
        AuthenticationMgr manager = new AuthenticationMgr();
        List<String> hosts = List.of("%", "10.%", "10.%.9", "10.1.%", "10.1.1.%", "10.1.1._", "10.1.1.1");
        for (String host : hosts) {
            manager.createUser((CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(
                    "create user 'spec'@'" + host + "'", ctx));
        }
        // every host stays a separate user
        for (String host : hosts) {
            Assertions.assertTrue(manager.doesUserExist(new UserIdentity("spec", host)), host);
        }
        checkMostSpecificHost(manager);

        // the order also holds for users loaded from an image
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        manager.saveV2(image.getImageWriter());
        AuthenticationMgr loaded = new AuthenticationMgr();
        loaded.loadV2(image.getMetaBlockReader());
        checkMostSpecificHost(loaded);
    }

    @Test
    public void testNarrowerPatternFirst() throws Exception {
        // {narrower, broader, a host that both match}: the first of each pair matches a strict subset
        String[][] cases = {
                {"10.%1%", "10._%", "10.1.1.2"},
                {"10.1.1._", "10.1.1.%", "10.1.1.2"},
                {"10.%.9", "10.%", "10.1.1.9"},
                {"10.1.1.__", "10.1.1.%__", "10.1.1.20"},
                {"10.%%%9", "10.%9%", "10.1.1.9"}};
        for (String[] c : cases) {
            for (List<String> order : List.of(List.of(c[0], c[1]), List.of(c[1], c[0]))) {
                AuthenticationMgr manager = new AuthenticationMgr();
                for (String host : order) {
                    manager.createUser((CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(
                            "create user 'pair'@'" + host + "'", ctx));
                }
                Assertions.assertEquals(new UserIdentity("pair", c[0]),
                        manager.getBestMatchedUserIdentity("pair", c[2]).getKey(), c[0] + " vs " + c[1]);
            }
        }
    }

    @Test
    public void testIpPatternBeforeDomain() throws Exception {
        AuthenticationMgr manager = new AuthenticationMgr();
        for (String host : List.of("'%'", "['host01']", "'10.%'", "'10.1.1.1'")) {
            manager.createUser((CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(
                    "create user 'kind'@" + host, ctx));
        }
        manager.setHostnameToIpSet(Map.of("host01", Set.of("10.1.1.1", "10.1.1.2", "11.1.1.1")));
        Assertions.assertEquals(new UserIdentity("kind", "10.1.1.1"),
                manager.getBestMatchedUserIdentity("kind", "10.1.1.1").getKey());
        Assertions.assertEquals(new UserIdentity("kind", "10.%"),
                manager.getBestMatchedUserIdentity("kind", "10.1.1.2").getKey());
        Assertions.assertEquals(new UserIdentity("kind", "host01", true),
                manager.getBestMatchedUserIdentity("kind", "11.1.1.1").getKey());
        Assertions.assertEquals(new UserIdentity("kind", "%"),
                manager.getBestMatchedUserIdentity("kind", "12.1.1.1").getKey());
    }

    @Test
    public void testIsRoleInSession() throws Exception {
        AuthenticationMgr masterManager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        AuthorizationMgr authorizationManager = ctx.getGlobalStateMgr().getAuthorizationMgr();

        String sql = "create role test_in_role_r1";
        CreateRoleStmt createStmt =
                (CreateRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        authorizationManager.createRole(createStmt);

        sql = "create role test_in_role_r2";
        createStmt = (CreateRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        authorizationManager.createRole(createStmt);

        sql = "create role test_in_role_r3";
        createStmt = (CreateRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        authorizationManager.createRole(createStmt);

        sql = "create role test_in_role_r4";
        createStmt = (CreateRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        authorizationManager.createRole(createStmt);

        sql = "grant test_in_role_r3 to role test_in_role_r2";
        GrantRoleStmt grantRoleStmt = (GrantRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        authorizationManager.grantRole(grantRoleStmt);

        sql = "grant test_in_role_r2 to role test_in_role_r1";
        grantRoleStmt = (GrantRoleStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        authorizationManager.grantRole(grantRoleStmt);

        sql = "create user test_in_role_u1 default role test_in_role_r1";
        CreateUserStmt stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.createUser(stmt);

        ctx.setCurrentUserIdentity(new UserIdentity("test_in_role_u1", "%"));
        ctx.setCurrentRoleIds(new UserIdentity("test_in_role_u1", "%"));

        Assertions.assertTrue(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r1")).getBoolean());
        Assertions.assertTrue(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r2")).getBoolean());
        Assertions.assertTrue(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r3")).getBoolean());

        Assertions.assertFalse(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r4")).getBoolean());

        sql = "create user test_in_role_u2 default role test_in_role_r2";
        stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.createUser(stmt);

        ctx.setCurrentUserIdentity(new UserIdentity("test_in_role_u2", "%"));
        ctx.setCurrentRoleIds(new UserIdentity("test_in_role_u2", "%"));

        Assertions.assertFalse(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r1")).getBoolean());
        Assertions.assertTrue(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r2")).getBoolean());
        Assertions.assertTrue(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r3")).getBoolean());

        ctx.setCurrentRoleIds(new HashSet<>());

        Assertions.assertFalse(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r1")).getBoolean());
        Assertions.assertFalse(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r2")).getBoolean());
        Assertions.assertFalse(ScalarOperatorFunctions.isRoleInSession(
                ConstantOperator.createVarchar("test_in_role_r3")).getBoolean());

        sql = "select is_role_in_session(v1) from (select 1 as v1) t";
        try {
            stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
            Assertions.fail();
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("IS_ROLE_IN_SESSION currently only supports constant parameters"));
        }

        sql = "select is_role_in_session(\"a\", \"b\") from (select 1 as v1) t";
        try {
            stmt = (CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
            Assertions.fail();
        } catch (AnalysisException e) {
            Assertions.assertTrue(e.getMessage().contains("IS_ROLE_IN_SESSION currently only supports a single parameter"));
        }
    }

    @Test
    public void testSetUserPropertyPersist() throws Exception {
        AuthenticationMgr masterManager = ctx.getGlobalStateMgr().getAuthenticationMgr();
        Assertions.assertTrue(masterManager.doesUserExist(UserIdentity.ROOT));

        // 1. create empty image
        UtFrameUtils.PseudoJournalReplayer.resetFollowerJournalQueue();
        UtFrameUtils.PseudoImage emptyImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(emptyImage.getImageWriter());

        // 2. update user property
        String sql = "set property for 'root' 'max_user_connections' = '555'";
        SetUserPropertyStmt setUserPropertyStmt = (SetUserPropertyStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx);
        masterManager.updateUserProperty("root", buildPropertyPairs(setUserPropertyStmt));
        Assertions.assertEquals(555, masterManager.getMaxConn("root"));

        // 3. save final image
        UtFrameUtils.PseudoImage finalImage = new UtFrameUtils.PseudoImage();
        masterManager.saveV2(finalImage.getImageWriter());

        // 4 verify replay...

        // 4.1 load empty image
        AuthenticationMgr followerManager = new AuthenticationMgr();
        SRMetaBlockReader srMetaBlockReader = new SRMetaBlockReaderV2(emptyImage.getJsonReader());
        followerManager.loadV2(srMetaBlockReader);

        // 4.2 replay update user property
        UserPropertyInfo userPropertyInfo = (UserPropertyInfo)
                UtFrameUtils.PseudoJournalReplayer.replayNextJournal(OperationType.OP_UPDATE_USER_PROP_V3);
        followerManager.replayUpdateUserProperty(userPropertyInfo);
        Assertions.assertEquals(555, followerManager.getMaxConn("root"));

        // 4.3 verify final image
        AuthenticationMgr finalManager = new AuthenticationMgr();
        srMetaBlockReader = new SRMetaBlockReaderV2(finalImage.getJsonReader());
        finalManager.loadV2(srMetaBlockReader);
        Assertions.assertTrue(finalManager.doesUserExist(UserIdentity.ROOT));
        Assertions.assertEquals(555, finalManager.getMaxConn("root"));
    }

    private static AuthenticationMgr createUsers(String... sqls) throws Exception {
        AuthenticationMgr manager = new AuthenticationMgr();
        for (String sql : sqls) {
            manager.createUser((CreateUserStmt) UtFrameUtils.parseStmtWithNewParser(sql, ctx));
        }
        return manager;
    }

    private static void checkUnderscoreIsLiteral(AuthenticationMgr manager) {
        // '_' sorts before lower-case letters, so a wildcard match would pick 'test__ta_user' for both.
        for (String name : List.of("testdata_user", "test__ta_user")) {
            Assertions.assertEquals(new UserIdentity(name, "%"),
                    manager.getBestMatchedUserIdentity(name, "10.1.1.1").getKey());
        }
        Assertions.assertNull(manager.getBestMatchedUserIdentity("testxxta_user", "10.1.1.1"));
        Assertions.assertNull(manager.getBestMatchedUserIdentity("testdataxuser", "10.1.1.1"));
        Assertions.assertNull(manager.getBestMatchedUserIdentity("TESTDATA_USER", "10.1.1.1"));
        Assertions.assertNull(manager.getBestMatchedUserIdentity(null, "10.1.1.1"));
    }

    @Test
    public void testUnderscoreInUserNameIsNotWildcard() throws Exception {
        AuthenticationMgr manager = createUsers(
                "create user 'testdata_user'@'%' identified by 'StrongPassword@123'",
                "create user 'test__ta_user'@'%' identified by 'StrongPassword@234'");
        checkUnderscoreIsLiteral(manager);

        // the matching state is rebuilt when users are loaded from an image
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        manager.saveV2(image.getImageWriter());
        AuthenticationMgr loaded = new AuthenticationMgr();
        loaded.loadV2(image.getMetaBlockReader());
        checkUnderscoreIsLiteral(loaded);
    }

    @Test
    public void testUnderscoreInLdapUserNameIsNotWildcard() throws Exception {
        boolean saved = Config.authentication_ldap_case_insensitive;
        try {
            Config.authentication_ldap_case_insensitive = true;
            AuthenticationMgr manager = createUsers(
                    "create user 'ldapdata_user'@'%' identified with authentication_ldap_simple",
                    "create user 'ldap__ta_user'@'%' identified with authentication_ldap_simple");
            // Two different names are not an ambiguous spelling of one directory account.
            Assertions.assertEquals("ldapdata_user",
                    manager.getBestMatchedUserIdentityForLogin("LdapData_User", "10.1.1.1").getKey().getUser());
            Assertions.assertEquals("ldap__ta_user",
                    manager.getBestMatchedUserIdentityForLogin("LDAP__ta_user", "10.1.1.1").getKey().getUser());
            Assertions.assertNull(manager.getBestMatchedUserIdentityForLogin("ldapxxta_user", "10.1.1.1"));
            Assertions.assertNull(manager.getBestMatchedUserIdentityForLogin(null, "10.1.1.1"));
            Assertions.assertTrue(manager.getLdapUsersCollidingByCase("ldapxxta_user").isEmpty());
        } finally {
            Config.authentication_ldap_case_insensitive = saved;
        }
    }
}
