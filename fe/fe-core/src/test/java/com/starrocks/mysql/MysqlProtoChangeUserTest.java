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

package com.starrocks.mysql;

import com.starrocks.authentication.AuthCredentials;
import com.starrocks.authentication.AuthenticationException;
import com.starrocks.authentication.AuthenticationHandler;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.MockedLocalMetaStore;
import com.starrocks.authorization.RBACMockedMetadataMgr;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.ErrorCode;
<<<<<<< HEAD
import com.starrocks.persist.EditLog;
=======
import com.starrocks.mysql.privilege.AuthPlugin;
>>>>>>> 8658f33 ([BugFix] Fix failed COM_CHANGE_USER returning OK and sending duplicate replies (#88890))
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.ConnectScheduler;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.sql.analyzer.Analyzer;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.CreateUserStmt;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.utframe.UtFrameUtils;
import mockit.Mock;
import mockit.MockUp;
<<<<<<< HEAD
=======
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
>>>>>>> 8658f33 ([BugFix] Fix failed COM_CHANGE_USER returning OK and sending duplicate replies (#88890))
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyShort;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.spy;

/**
 * Test cases for MysqlProto.changeUser function
 * This test covers various scenarios including successful user changes,
 * authentication failures, database switching, and error recovery.
 */
public class MysqlProtoChangeUserTest {
    private ConnectContext context;
    private AuthenticationMgr authMgr;
    private int sendAndFlushCount;

    @BeforeEach
    public void setUp() throws Exception {
<<<<<<< HEAD
        // Mock EditLog to prevent NullPointerException
        EditLog editLog = spy(new EditLog(null));
        doNothing().when(editLog).logEdit(anyShort(), any());
        GlobalStateMgr.getCurrentState().setEditLog(editLog);
        
=======
        sendAndFlushCount = 0;

>>>>>>> 8658f33 ([BugFix] Fix failed COM_CHANGE_USER returning OK and sending duplicate replies (#88890))
        // Initialize test context
        context = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        context.setQualifiedUser("root");
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.setDatabase("test_db");
        context.setCapability(MysqlCapability.DEFAULT_CAPABILITY);

        // Mock MysqlChannel
        new MockUp<MysqlChannel>() {
            @Mock
            public void sendAndFlush(ByteBuffer packet) throws IOException {
                sendAndFlushCount++;
            }

            @Mock
            public String getRemoteIp() {
                return "127.0.0.1";
            }
        };

        // Initialize authentication manager
        authMgr = new AuthenticationMgr();
        GlobalStateMgr.getCurrentState().setAuthenticationMgr(authMgr);

        // Create test users
        createTestUsers();
    }

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    private void createTestUsers() throws Exception {
        // Create user1 with password
        CreateUserStmt createUser1 = (CreateUserStmt) SqlParser
                .parse("create user user1 identified with mysql_native_password by 'password1'", 32).get(0);
        Analyzer.analyze(createUser1, context);
        authMgr.createUser(createUser1);
        
        // Create user2 with password
        CreateUserStmt createUser2 = (CreateUserStmt) SqlParser
                .parse("create user user2 identified with mysql_native_password by 'password2'", 32).get(0);
        Analyzer.analyze(createUser2, context);
        authMgr.createUser(createUser2);
        
        // Create user3 with empty password
        CreateUserStmt createUser3 = (CreateUserStmt) SqlParser
                .parse("create user user3 identified with mysql_native_password by ''", 32).get(0);
        Analyzer.analyze(createUser3, context);
        authMgr.createUser(createUser3);
    }

    /**
     * Test change user with invalid packet format
     */
    @Test
    public void testChangeUserInvalidPacket() throws IOException {
        // Create invalid packet (wrong command code)
        ByteBuffer invalidPacket = ByteBuffer.allocate(10);
        invalidPacket.put((byte) 0x01); // Wrong command code
        invalidPacket.put("test".getBytes(StandardCharsets.UTF_8));
        invalidPacket.flip();

        // Ensure error reporting writes directly to the passed context even without thread-local state
        ConnectContext.remove();
        boolean result = MysqlProto.changeUser(context, invalidPacket);

        // Verify failure
        Assertions.assertFalse(result, "Change user should fail with invalid packet");
        Assertions.assertTrue(context.getState().isError());
        Assertions.assertEquals(ErrorCode.ERR_NOT_SUPPORTED_AUTH_MODE, context.getState().getErrorCode());
        Assertions.assertEquals(ErrorCode.ERR_NOT_SUPPORTED_AUTH_MODE.formatErrorMsg(),
                context.getState().getErrorMessage());
        Assertions.assertEquals(0, sendAndFlushCount, "changeUser should leave response sending to caller");
    }

    /**
     * Test change user with authentication failure
     */
    @Test
    public void testChangeUserAuthenticationFailure() throws IOException {
        // Create change user packet with wrong password
        ByteBuffer changeUserPacket = createChangeUserPacket("user1", "wrong_password", "new_db");

        // Save original user info for verification
        String originalUser = context.getQualifiedUser();
        String originalDb = context.getDatabase();
        UserIdentity originalUserIdentity = context.getCurrentUserIdentity();

        // Execute change user
        boolean result = MysqlProto.changeUser(context, changeUserPacket);

        // Verify failure and rollback
        Assertions.assertFalse(result, "Change user should fail with wrong password");
        Assertions.assertTrue(context.getState().isError());
        Assertions.assertEquals(ErrorCode.ERR_AUTHENTICATION_FAIL, context.getState().getErrorCode());
        Assertions.assertTrue(context.getState().getErrorMessage().contains("Access denied for user 'user1'"),
                context.getState().getErrorMessage());
        Assertions.assertEquals(0, sendAndFlushCount, "changeUser should leave response sending to caller");
        Assertions.assertEquals(originalUser, context.getQualifiedUser());
        Assertions.assertEquals(originalDb, context.getDatabase());
        Assertions.assertEquals(originalUserIdentity, context.getCurrentUserIdentity());
    }

    /**
     * Test change user with non-existent user
     */
    @Test
    public void testChangeUserNonExistentUser() throws IOException {
        // Create change user packet for non-existent user
        ByteBuffer changeUserPacket = createChangeUserPacket("nonexistent", "password", "new_db");

        // Save original user info for verification
        String originalUser = context.getQualifiedUser();
        String originalDb = context.getDatabase();
        UserIdentity originalUserIdentity = context.getCurrentUserIdentity();

        // Execute change user
        boolean result = MysqlProto.changeUser(context, changeUserPacket);

        // Verify failure and rollback
        Assertions.assertFalse(result, "Change user should fail for non-existent user");
        Assertions.assertTrue(context.getState().isError());
        Assertions.assertEquals(ErrorCode.ERR_AUTHENTICATION_FAIL, context.getState().getErrorCode());
        Assertions.assertTrue(context.getState().getErrorMessage().contains("Access denied for user 'nonexistent'"),
                context.getState().getErrorMessage());
        Assertions.assertEquals(0, sendAndFlushCount, "changeUser should leave response sending to caller");
        Assertions.assertEquals(originalUser, context.getQualifiedUser());
        Assertions.assertEquals(originalDb, context.getDatabase());
        Assertions.assertEquals(originalUserIdentity, context.getCurrentUserIdentity());
    }

    @Test
    public void testChangeUserAuthExceptionWithoutErrorCodeFallsBackToAuthFail() throws IOException {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(MysqlCommand.COM_CHANGE_USER.getCommandCode());
        serializer.writeNulTerminateString("user1");
        // Empty payload under OIDC plugin causes handshakeCredentials() to throw AuthenticationException without ErrorCode
        serializer.writeInt1(0);
        serializer.writeInt1(0);
        serializer.writeInt2(33);
        serializer.writeNulTerminateString(AuthPlugin.Client.AUTHENTICATION_OPENID_CONNECT_CLIENT.toString());

        boolean result = MysqlProto.changeUser(context, serializer.toByteBuffer());

        Assertions.assertFalse(result);
        Assertions.assertTrue(context.getState().isError());
        Assertions.assertEquals(ErrorCode.ERR_AUTHENTICATION_FAIL, context.getState().getErrorCode());
        Assertions.assertEquals("Malformed JWT", context.getState().getErrorMessage());
        Assertions.assertEquals(0, sendAndFlushCount);
        Assertions.assertEquals("root", context.getQualifiedUser());
        Assertions.assertEquals(UserIdentity.ROOT, context.getCurrentUserIdentity());
    }

    @Test
    public void testChangeUserAuthExceptionPreservesErrorCodeAndRevertsIdentity() throws IOException {
        Set<Long> originalRoles = Set.of(42L);
        context.setCurrentRoleIds(originalRoles);

        new MockUp<AuthenticationHandler>() {
            @Mock
            public UserIdentity authenticate(ConnectContext ctx, AuthCredentials cred) throws AuthenticationException {
                ctx.setQualifiedUser("user1");
                ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp("user1", "%"));
                ctx.setCurrentRoleIds(Set.of(99L));
                throw new AuthenticationException(ErrorCode.ERR_GROUP_ACCESS_DENY, "user1", "g1", "g2");
            }
        };

        ByteBuffer changeUserPacket = createChangeUserPacket("user1", "password1", null);
        boolean result = MysqlProto.changeUser(context, changeUserPacket);

        Assertions.assertFalse(result);
        Assertions.assertTrue(context.getState().isError());
        Assertions.assertEquals(ErrorCode.ERR_GROUP_ACCESS_DENY, context.getState().getErrorCode());
        Assertions.assertEquals(0, sendAndFlushCount);
        Assertions.assertEquals("root", context.getQualifiedUser());
        Assertions.assertEquals(UserIdentity.ROOT, context.getCurrentUserIdentity());
        Assertions.assertEquals(originalRoles, context.getCurrentRoleIds());
    }

    /**
     * Test change user with database switching failure
     */
    @Test
    public void testChangeUserDatabaseSwitchFailure() throws IOException {
        // Create change user packet with non-existent database
        ByteBuffer changeUserPacket = createChangeUserPacket("user1", "password1", "nonexistent_db");
        
        // Mock ConnectScheduler to return success
        new MockUp<ConnectScheduler>() {
            @Mock
            public com.starrocks.common.Pair<Boolean, String> onUserChanged(
                    ConnectContext context, String previousUser, String newUser) {
                return new com.starrocks.common.Pair<>(true, "");
            }
        };
        
        // Mock ExecuteEnv
        new MockUp<ExecuteEnv>() {
            @Mock
            public ConnectScheduler getScheduler() {
                return new ConnectScheduler(1000);
            }
        };
        
        // Save original user info for verification
        String originalUser = context.getQualifiedUser();
        String originalDb = context.getDatabase();
        UserIdentity originalUserIdentity = context.getCurrentUserIdentity();
        
        // Execute change user
        boolean result = MysqlProto.changeUser(context, changeUserPacket);
        
        // Verify failure and rollback
        Assertions.assertFalse(result, "Change user should fail when database switch fails");
        Assertions.assertTrue(context.getState().isError());
        Assertions.assertEquals(0, sendAndFlushCount);
        Assertions.assertEquals(originalUser, context.getQualifiedUser());
        Assertions.assertEquals(originalDb, context.getDatabase());
        Assertions.assertEquals(originalUserIdentity, context.getCurrentUserIdentity());
    }

    /**
     * Test change user with ConnectScheduler failure
     */
    @Test
    public void testChangeUserSchedulerFailure() throws IOException {
        // Create change user packet without database to avoid database switch failure
        ByteBuffer changeUserPacket = createChangeUserPacket("user1", "password1", null);
        
        // Mock ConnectScheduler to return failure
        new MockUp<ConnectScheduler>() {
            @Mock
            public com.starrocks.common.Pair<Boolean, String> onUserChanged(
                    ConnectContext context, String previousUser, String newUser) {
                return new com.starrocks.common.Pair<>(false, "Too many connections");
            }
        };
        
        // Mock ExecuteEnv
        new MockUp<ExecuteEnv>() {
            @Mock
            public ConnectScheduler getScheduler() {
                return new ConnectScheduler(1000);
            }
        };
        
        // Save original user info for verification
        String originalUser = context.getQualifiedUser();
        String originalDb = context.getDatabase();
        UserIdentity originalUserIdentity = context.getCurrentUserIdentity();
        
        // Execute change user
        boolean result = MysqlProto.changeUser(context, changeUserPacket);
        
        // Verify failure and rollback
        Assertions.assertFalse(result, "Change user should fail when scheduler rejects");
        Assertions.assertTrue(context.getState().isError());
        Assertions.assertEquals(0, sendAndFlushCount);
        Assertions.assertEquals(originalUser, context.getQualifiedUser());
        Assertions.assertEquals(originalDb, context.getDatabase());
        Assertions.assertEquals(originalUserIdentity, context.getCurrentUserIdentity());
        Assertions.assertEquals(ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS, context.getState().getErrorCode());
    }

    /**
     * Test change user without database specification
     */
    @Test
    public void testChangeUserWithoutDatabase() throws IOException {
        // Create change user packet without database
        ByteBuffer changeUserPacket = createChangeUserPacket("user1", "password1", null);
        
        // Mock ConnectScheduler to return success
        new MockUp<ConnectScheduler>() {
            @Mock
            public com.starrocks.common.Pair<Boolean, String> onUserChanged(
                    ConnectContext context, String previousUser, String newUser) {
                return new com.starrocks.common.Pair<>(true, "");
            }
        };
        
        // Mock ExecuteEnv
        new MockUp<ExecuteEnv>() {
            @Mock
            public ConnectScheduler getScheduler() {
                return new ConnectScheduler(1000);
            }
        };
        
        // Execute change user
        boolean result = MysqlProto.changeUser(context, changeUserPacket);
        
        // Verify success - database should remain unchanged
        Assertions.assertTrue(result, "Change user should succeed without database change");
        Assertions.assertFalse(context.getState().isError());
        Assertions.assertEquals(0, sendAndFlushCount);
        Assertions.assertEquals("user1", context.getQualifiedUser());
        Assertions.assertEquals("test_db", context.getDatabase()); // Should remain original
    }

    /**
     * Test change user with database recovery on ConnectScheduler failure
     * This test verifies that when ConnectScheduler.onUserChanged() fails,
     * the database is properly recovered to its original state.
     */
    @Test
    public void testChangeUserDatabaseRecoveryOnSchedulerFailure() throws IOException {
        // Set up mock database environment similar to UseDbTest
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();
        MockedLocalMetaStore localMetastore = new MockedLocalMetaStore(globalStateMgr, globalStateMgr.getRecycleBin(), null);
        localMetastore.init();
        globalStateMgr.setLocalMetastore(localMetastore);

        RBACMockedMetadataMgr metadataMgr =
                new RBACMockedMetadataMgr(localMetastore, globalStateMgr.getConnectorMgr());
        globalStateMgr.setMetadataMgr(metadataMgr);
        
        // Set up user identity with ROOT privileges
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.setCurrentRoleIds(UserIdentity.ROOT);
        
        // Set up initial database state
        String originalDb = "db";
        String newDb = "db1";
        context.setDatabase(originalDb);
        
        // Create change user packet with database change
        ByteBuffer changeUserPacket = createChangeUserPacket("user1", "password1", newDb);
        
        // Mock Authorizer to allow database access
        new MockUp<Authorizer>() {
            @Mock
            public static void checkAnyActionOnOrInDb(ConnectContext context, String catalogName, String dbName) 
                    throws AccessDeniedException {
                // Allow access to all databases for testing
            }
        };
        
        // Mock ConnectScheduler to return failure (simulating user limit reached)
        new MockUp<ConnectScheduler>() {
            @Mock
            public com.starrocks.common.Pair<Boolean, String> onUserChanged(
                    ConnectContext context, String previousUser, String newUser) {
                return new com.starrocks.common.Pair<>(false, "Too many connections");
            }
        };
        
        // Mock ExecuteEnv
        new MockUp<ExecuteEnv>() {
            @Mock
            public ConnectScheduler getScheduler() {
                return new ConnectScheduler(1000);
            }
        };
        
        // Save original user info for verification
        String originalUser = context.getQualifiedUser();
        UserIdentity originalUserIdentity = context.getCurrentUserIdentity();
        
        // Execute change user
        boolean result = MysqlProto.changeUser(context, changeUserPacket);
        
        // Verify failure and database recovery
        Assertions.assertFalse(result, "Change user should fail when scheduler rejects");
        Assertions.assertTrue(context.getState().isError());
        Assertions.assertEquals(0, sendAndFlushCount);
        Assertions.assertEquals(originalUser, context.getQualifiedUser(), "User should be reverted");
        Assertions.assertEquals(originalUserIdentity, context.getCurrentUserIdentity(), "User identity should be reverted");
        Assertions.assertEquals(originalDb, context.getDatabase(), "Database should be recovered to original");
        Assertions.assertEquals(ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS, context.getState().getErrorCode());
    }

    /**
     * Test change user with database recovery on database change failure
     * This test verifies that when database change fails, the user identity
     * is properly reverted to its original state.
     */
    @Test
    public void testChangeUserUserRecoveryOnDatabaseChangeFailure() throws IOException {
        // Create change user packet with non-existent database
        ByteBuffer changeUserPacket = createChangeUserPacket("user1", "password1", "nonexistent_db");
        
        // Mock ConnectScheduler to return success (we want to test database failure, not scheduler failure)
        new MockUp<ConnectScheduler>() {
            @Mock
            public com.starrocks.common.Pair<Boolean, String> onUserChanged(
                    ConnectContext context, String previousUser, String newUser) {
                return new com.starrocks.common.Pair<>(true, "");
            }
        };
        
        // Mock ExecuteEnv
        new MockUp<ExecuteEnv>() {
            @Mock
            public ConnectScheduler getScheduler() {
                return new ConnectScheduler(1000);
            }
        };
        
        // Save original user info for verification
        String originalUser = context.getQualifiedUser();
        String originalDb = context.getDatabase();
        UserIdentity originalUserIdentity = context.getCurrentUserIdentity();
        
        // Execute change user
        boolean result = MysqlProto.changeUser(context, changeUserPacket);
        
        // Verify failure and user recovery
        Assertions.assertFalse(result, "Change user should fail when database change fails");
        Assertions.assertTrue(context.getState().isError());
        Assertions.assertEquals(0, sendAndFlushCount);
        Assertions.assertEquals(originalUser, context.getQualifiedUser(), "User should be reverted");
        Assertions.assertEquals(originalUserIdentity, context.getCurrentUserIdentity(), "User identity should be reverted");
        Assertions.assertEquals(originalDb, context.getDatabase(), "Database should remain original");
    }

    /**
     * Helper method to create a change user packet
     */
    private ByteBuffer createChangeUserPacket(String username, String password, String database) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        
        // Command code for COM_CHANGE_USER
        serializer.writeInt1(MysqlCommand.COM_CHANGE_USER.getCommandCode());
        
        // Username
        serializer.writeNulTerminateString(username);
        
        // Auth response (password)
        byte[] authResponse;
        if (password.isEmpty()) {
            authResponse = MysqlPassword.EMPTY_PASSWORD;
        } else {
            // For testing, we'll use the password directly as auth response
            // In real scenario, this would be scrambled
            authResponse = password.getBytes(StandardCharsets.UTF_8);
        }
        serializer.writeInt1(authResponse.length);
        serializer.writeBytes(authResponse);
        
        // Database name (null-terminated)
        if (database != null) {
            serializer.writeNulTerminateString(database);
        } else {
            serializer.writeInt1(0); // Empty string
        }
        
        // Character set
        serializer.writeInt2(33); // UTF8
        
        // Plugin name (empty for mysql_native_password)
        serializer.writeNulTerminateString("");
        
        return serializer.toByteBuffer();
    }
}