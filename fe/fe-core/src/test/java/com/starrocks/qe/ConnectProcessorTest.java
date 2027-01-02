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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/test/java/org/apache/doris/qe/ConnectProcessorTest.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.qe;

import com.google.common.base.Strings;
import com.google.common.collect.Sets;
import com.starrocks.analysis.AccessTestUtil;
import com.starrocks.authentication.AccessControlContext;
import com.starrocks.authentication.AuthenticationException;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.authentication.AuthenticationProvider;
import com.starrocks.authentication.PlainPasswordAuthenticationProvider;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.mysql.MysqlCapability;
import com.starrocks.mysql.MysqlChannel;
import com.starrocks.mysql.MysqlColType;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.mysql.MysqlEofPacket;
import com.starrocks.mysql.MysqlErrPacket;
import com.starrocks.mysql.MysqlOkPacket;
import com.starrocks.mysql.MysqlPackageDecoder;
import com.starrocks.mysql.MysqlPassword;
import com.starrocks.mysql.MysqlProto;
import com.starrocks.mysql.MysqlSerializer;
import com.starrocks.mysql.RequestPackage;
import com.starrocks.plugin.AuditEvent;
import com.starrocks.plugin.AuditEvent.AuditEventBuilder;
import com.starrocks.proto.PQueryStatistics;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.WarehouseManager;
import com.starrocks.service.ExecuteEnv;
import com.starrocks.service.arrow.flight.sql.ArrowFlightSqlConnectProcessor;
import com.starrocks.sql.analyzer.AnalyzerUtils;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.analyzer.DDLTestBase;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.common.AuditEncryptionChecker;
import com.starrocks.sql.common.LargeInPredicateException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.TMasterOpRequest;
import com.starrocks.thrift.TMasterOpResult;
import com.starrocks.thrift.TResultBatch;
import com.starrocks.thrift.TResultSinkType;
import com.starrocks.thrift.TUserIdentity;
import com.starrocks.thrift.TWorkGroup;
import com.starrocks.transaction.ExplicitTxnStatementValidator;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.DefaultWarehouse;
import com.starrocks.warehouse.cngroup.WarehouseComputeResourceProvider;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.xnio.StreamConnection;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

public class ConnectProcessorTest extends DDLTestBase {
    private static ByteBuffer initDbPacket;
    private static ByteBuffer initWarehousePacket;
    private static ByteBuffer changeUserPacket;
    private static ByteBuffer resetConnectionPacket;
    private static ByteBuffer pingPacket;
    private static ByteBuffer quitPacket;
    private static ByteBuffer queryPacket;
    private static ByteBuffer fieldListPacket;
    private static AuditEventBuilder auditBuilder = new AuditEventBuilder();
    private static ConnectContext myContext;

    private static StreamConnection connection;

    static {
        connection = Mockito.mock(StreamConnection.class);
        java.net.InetSocketAddress mockAddr = new java.net.InetSocketAddress("127.0.0.1", 12345);
        Mockito.when(connection.getPeerAddress()).thenReturn(mockAddr);
    }

    private static PQueryStatistics statistics = new PQueryStatistics();

    @BeforeAll
    public static void setUpClass() {
        FeConstants.runningUnitTest = false;
        // Init Database packet
        {
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(2);
            serializer.writeEofString("testDb1");
            initDbPacket = serializer.toByteBuffer();
        }

        // Init Warehouse packet
        {
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(2);
            serializer.writeEofString("'warehouse aaa'");
            initWarehousePacket = serializer.toByteBuffer();
        }

        // Change user packet
        {
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(17);
            // code
            serializer.writeInt1(17);
            // user name
            serializer.writeNulTerminateString("starrocks-user");
            // plugin data
            serializer.writeInt1(20);
            byte[] buf = new byte[20];
            for (int i = 0; i < 20; ++i) {
                buf[i] = (byte) ('a' + i);
            }
            serializer.writeBytes(buf);
            // database
            serializer.writeNulTerminateString("testDb");
            // character set
            serializer.writeInt2(33);
            changeUserPacket = serializer.toByteBuffer();
        }

        // Reset connection packet
        {
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(31);
            resetConnectionPacket = serializer.toByteBuffer();
        }

        // Ping packet
        {
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(14);
            pingPacket = serializer.toByteBuffer();
        }

        // Quit packet
        {
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(1);
            quitPacket = serializer.toByteBuffer();
        }

        // Query packet
        {
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(3);
            serializer.writeEofString("select * from a");
            queryPacket = serializer.toByteBuffer();
        }

        // Field list packet
        {
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(4);
            serializer.writeNulTerminateString("testTable1");
            serializer.writeEofString("");
            fieldListPacket = serializer.toByteBuffer();
        }

        statistics.scanBytes = 0L;
        statistics.scanRows = 0L;
        DDLTestBase.beforeAll();
    }

    @BeforeEach
    public void setUp() throws Exception {
        initDbPacket.clear();
        initWarehousePacket.clear();
        pingPacket.clear();
        quitPacket.clear();
        queryPacket.clear();
        fieldListPacket.clear();
        changeUserPacket.clear();
        resetConnectionPacket.clear();
        // Mock
        MysqlChannel channel = Mockito.mock(MysqlChannel.class);
        Mockito.when(channel.getRemoteHostPortString()).thenReturn("127.0.0.1:12345");
        myContext = new ConnectContext(connection);
        Deencapsulation.setField(myContext, "mysqlChannel", channel);
        super.setUp();
    }

    private static MysqlChannel mockChannel(ByteBuffer packet) {
        try {
            MysqlChannel channel = Mockito.mock(MysqlChannel.class);
            Mockito.when(channel.fetchOnePacket()).thenReturn(packet);
            Mockito.when(channel.getRemoteHostPortString()).thenReturn("127.0.0.1:12345");
            return channel;
        } catch (IOException e) {
            return null;
        }
    }

    private static ConnectContext initMockContext(MysqlChannel channel, GlobalStateMgr globalStateMgr) {
        ConnectContext context = Mockito.spy(new ConnectContext(connection) {
            private boolean firstTimeToSetCommand = true;

            @Override
            public void setKilled() {
                myContext.setKilled();
            }

            @Override
            public MysqlSerializer getSerializer() {
                return myContext.getSerializer();
            }

            @Override
            public QueryState getState() {
                return myContext.getState();
            }

            @Override
            public void setStartTime() {
                myContext.setStartTime();
            }

            @Override
            public String getDatabase() {
                return myContext.getDatabase();
            }

            @Override
            public void setCommand(MysqlCommand command) {
                if (firstTimeToSetCommand) {
                    myContext.setCommand(command);
                    firstTimeToSetCommand = false;
                } else {
                    super.setCommand(command);
                }
            }
        });

        Mockito.doReturn(channel).when(context).getMysqlChannel();
        Mockito.doReturn(false).doReturn(true).doReturn(false).when(context).isKilled();
        Mockito.doReturn(globalStateMgr).when(context).getGlobalStateMgr();
        Mockito.doReturn(auditBuilder).when(context).getAuditEventBuilder();
        Mockito.doReturn("testCluster:user").when(context).getQualifiedUser();
        Mockito.doReturn(UserIdentity.ROOT).when(context).getCurrentUserIdentity();
        Mockito.doReturn(0L).when(context).getStartTime();
        Mockito.doReturn(1L).when(context).getReturnRows();
        Mockito.doNothing().when(context).setStmtId(Mockito.anyLong());
        Mockito.doReturn(1L).when(context).getStmtId();
        // Unique per context, as each statement's execution id is in production: StmtExecutor refuses a statement
        // whose execution id another context's statement holds.
        Mockito.doReturn(UUIDUtil.genTUniqueId()).when(context).getExecutionId();
        Mockito.doReturn(MysqlCapability.DEFAULT_CAPABILITY).when(context).getCapability();
        Mockito.doReturn(new AccessControlContext()).when(context).getAccessControlContext();
        Mockito.doReturn(new PlainPasswordAuthenticationProvider(MysqlPassword.EMPTY_PASSWORD))
                .when(context).getAuthenticationProvider();

        return context;
    }

    @Test
    public void testStmtCloseUsesLittleEndianStatementId() throws Exception {
        int stmtId = 0x01020304;
        for (ByteOrder byteOrder : new ByteOrder[] {ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN}) {
            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(MysqlCommand.COM_STMT_CLOSE.getCommandCode());
            serializer.writeInt4(stmtId);
            MysqlChannel channel = mockChannel(serializer.toByteBuffer().order(byteOrder));
            ConnectContext ctx = initMockContext(channel, GlobalStateMgr.getCurrentState());
            PrepareStmtContext preparedStmt = new PrepareStmtContext(createMockPrepareStmt("SELECT 1"), ctx, null);
            ctx.putPreparedStmt(String.valueOf(stmtId), preparedStmt);
            ctx.putPreparedStmt(String.valueOf(Integer.reverseBytes(stmtId)), preparedStmt);

            ConnectProcessor processor = new ConnectProcessor(ctx);
            processor.processOnce();

            Assertions.assertNull(ctx.getPreparedStmt(String.valueOf(stmtId)), byteOrder.toString());
            Assertions.assertSame(preparedStmt, ctx.getPreparedStmt(String.valueOf(Integer.reverseBytes(stmtId))));
            Assertions.assertEquals(QueryState.MysqlStateType.NOOP, ctx.getState().getStateType());
            Mockito.verify(channel, Mockito.never()).sendAndFlush(Mockito.any(ByteBuffer.class));
        }
    }

    @Test
    public void testStmtCloseFromPackageDecoder() throws Exception {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt4(5); // three-byte payload length followed by sequence ID 0
        serializer.writeInt1(MysqlCommand.COM_STMT_CLOSE.getCommandCode());
        serializer.writeInt4(1);
        MysqlPackageDecoder decoder = new MysqlPackageDecoder();
        decoder.consume(serializer.toByteBuffer());
        RequestPackage request = decoder.poll();
        Assertions.assertNotNull(request);

        MysqlChannel channel = mockChannel(request.byteBuffer());
        ConnectContext ctx = initMockContext(channel, GlobalStateMgr.getCurrentState());
        ctx.putPreparedStmt("1", new PrepareStmtContext(createMockPrepareStmt("SELECT 1"), ctx, null));

        new ConnectProcessor(ctx).processOnce(request);

        Assertions.assertNull(ctx.getPreparedStmt("1"));
        Assertions.assertEquals(QueryState.MysqlStateType.NOOP, ctx.getState().getStateType());
        Mockito.verify(channel, Mockito.never()).sendAndFlush(Mockito.any(ByteBuffer.class));
    }

    @Test
    public void testStmtCloseAfterLargeExecutePacket() throws Exception {
        int stmtId = 1;
        String value = "x".repeat(16 * 1024);
        MysqlSerializer execute = MysqlSerializer.newInstance();
        execute.writeInt1(MysqlCommand.COM_STMT_EXECUTE.getCommandCode());
        execute.writeInt4(stmtId);
        execute.writeInt1(0); // flags
        execute.writeInt4(1); // iteration count
        execute.writeInt1(0); // null bitmap
        execute.writeInt1(1); // new parameter types
        execute.writeInt2(MysqlColType.MYSQL_TYPE_STRING.getCode());
        execute.writeLenEncodedString(value);

        MysqlSerializer close = MysqlSerializer.newInstance();
        close.writeInt1(MysqlCommand.COM_STMT_CLOSE.getCommandCode());
        close.writeInt4(stmtId);

        MysqlSerializer packets = MysqlSerializer.newInstance();
        for (ByteBuffer payload : new ByteBuffer[] {execute.toByteBuffer(), close.toByteBuffer()}) {
            packets.writeInt1(payload.remaining() & 0xff);
            packets.writeInt2(payload.remaining() >> 8);
            packets.writeInt1(0); // each command starts a new packet sequence
            packets.writeBytes(payload.array());
        }
        ByteBuffer input = packets.toByteBuffer();
        MysqlChannel channel = Mockito.spy(new MysqlChannel(connection) {
            @Override
            public int realNetRead(ByteBuffer destination) {
                if (!input.hasRemaining()) {
                    return -1;
                }
                int length = Math.min(destination.remaining(), input.remaining());
                for (int i = 0; i < length; i++) {
                    destination.put(input.get());
                }
                return length;
            }
        });
        Mockito.doNothing().when(channel).sendAndFlush(Mockito.any(ByteBuffer.class));
        ConnectContext ctx = initMockContext(channel, GlobalStateMgr.getCurrentState());
        Deencapsulation.setField(ctx.getSessionVariable(), "auditExecuteStmt", false);
        PrepareStmt prepareStmt = (PrepareStmt) com.starrocks.sql.parser.SqlParser.parse(
                "SELECT ?", ctx.getSessionVariable()).get(0);
        ctx.putPreparedStmt(String.valueOf(stmtId), new PrepareStmtContext(prepareStmt, ctx, null));
        ConnectProcessor processor = new ConnectProcessor(ctx);

        try (MockedConstruction<StmtExecutor> executors = Mockito.mockConstruction(StmtExecutor.class)) {
            processor.processOnce();
            Assertions.assertFalse(ctx.getState().isError(), ctx.getState().getErrorMessage());
            Assertions.assertEquals(1, executors.constructed().size());
            Mockito.verify(executors.constructed().get(0)).execute();
            Assertions.assertNotNull(ctx.getPreparedStmt(String.valueOf(stmtId)));
            Mockito.clearInvocations(channel);

            processor.processOnce();

            Assertions.assertNull(ctx.getPreparedStmt(String.valueOf(stmtId)));
            Assertions.assertEquals(QueryState.MysqlStateType.NOOP, ctx.getState().getStateType());
            Mockito.verify(channel, Mockito.never()).sendAndFlush(Mockito.any(ByteBuffer.class));
        }
    }

    @Test
    public void testQuit() throws IOException {
        ConnectContext ctx = initMockContext(mockChannel(quitPacket), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_QUIT, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket);
        Assertions.assertTrue(myContext.isKilled());
    }

    @Test
    public void testInitDb() throws IOException {
        ConnectContext ctx = initMockContext(mockChannel(initDbPacket), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_INIT_DB, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket);
    }

    /**
     * A connection whose handshake was answered before the login completed (an OAuth2 user waiting
     * for the browser callback) used to be able to switch databases, list columns and so probe which
     * databases exist, because only the statement commands asked the provider whether the login had
     * completed. Every command but ping / quit now asks, and gets the same answer the first
     * statement would: the authorization URL.
     */
    @Test
    public void testACommandOnAPendingLoginIsRefusedWithTheAuthorizationUrl() throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(initDbPacket), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        AuthenticationProvider provider = Mockito.mock(AuthenticationProvider.class);
        Mockito.doThrow(new AuthenticationException(ErrorCode.ERR_OAUTH2_NOT_AUTHENTICATED,
                        "https://idp.example.com/auth?response_type=code"))
                .when(provider).checkLoginSuccess(Mockito.anyInt(), Mockito.any());
        Mockito.doReturn(provider).when(ctx).getAuthenticationProvider();
        ctx.setThreadLocalInfo();

        new ConnectProcessor(ctx).processOnce();

        Assertions.assertEquals(MysqlCommand.COM_INIT_DB, myContext.getCommand());
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertTrue(ctx.getState().getErrorMessage().contains("response_type=code"),
                ctx.getState().getErrorMessage());
        Assertions.assertTrue(ctx.getDatabase() == null || ctx.getDatabase().isEmpty(),
                "the database switch must not have happened");

        // COM_FIELD_LIST is refused the same way: no column listing before the login completes.
        ConnectContext listing = initMockContext(mockChannel(fieldListPacket), GlobalStateMgr.getCurrentState());
        myContext.setDatabase("testDb1");
        Mockito.doReturn(provider).when(listing).getAuthenticationProvider();
        listing.setThreadLocalInfo();
        new ConnectProcessor(listing).processOnce();
        Assertions.assertEquals(MysqlCommand.COM_FIELD_LIST, myContext.getCommand());
        Assertions.assertTrue(listing.getState().isError());
        Assertions.assertTrue(listing.getState().getErrorMessage().contains("response_type=code"));

        // Ping is how a client keeps the connection alive while the user is in the browser.
        ConnectContext pinging = initMockContext(mockChannel(pingPacket), GlobalStateMgr.getCurrentState());
        Mockito.doReturn(provider).when(pinging).getAuthenticationProvider();
        pinging.setThreadLocalInfo();
        new ConnectProcessor(pinging).processOnce();
        Assertions.assertEquals(MysqlCommand.COM_PING, myContext.getCommand());
        Assertions.assertFalse(pinging.getState().isError());

        // ... and the user may give up.
        ConnectContext quitting = initMockContext(mockChannel(quitPacket), GlobalStateMgr.getCurrentState());
        Mockito.doReturn(provider).when(quitting).getAuthenticationProvider();
        quitting.setThreadLocalInfo();
        new ConnectProcessor(quitting).processOnce();
        Assertions.assertEquals(MysqlCommand.COM_QUIT, myContext.getCommand());
        Assertions.assertFalse(quitting.getState().isError());
    }

    /**
     * The gate asks the provider; a provider with nothing to wait for (a password login, whose
     * checkLoginSuccess is the no-op default) lets every command through as before.
     */
    @Test
    public void testACompletedLoginIsNotGated() throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(initDbPacket), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        Mockito.doReturn(new PlainPasswordAuthenticationProvider(new byte[0])).when(ctx).getAuthenticationProvider();
        ctx.setThreadLocalInfo();

        new ConnectProcessor(ctx).processOnce();

        Assertions.assertEquals(MysqlCommand.COM_INIT_DB, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket);
    }

    @Test
    public void testInitDbFail() throws IOException {
        ConnectContext ctx = initMockContext(mockChannel(initDbPacket), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_INIT_DB, myContext.getCommand());
        Assertions.assertFalse(myContext.getState().toResponsePacket() instanceof MysqlErrPacket);
    }

    // A driver that switches with COM_INIT_DB "warehouse <name>" (pymysql select_db, mysql_select_db) needs the
    // same USAGE as SET WAREHOUSE, and none for the default warehouse.
    @Test
    public void testInitWarehouseChecksUsage() throws IOException {
        List<String> checked = new ArrayList<>();
        new MockUp<WarehouseManager>() {
            @Mock
            public boolean warehouseExists(String name) {
                return true;
            }
        };
        new MockUp<Authorizer>() {
            @Mock
            public void checkWarehouseAction(ConnectContext context, String name, PrivilegeType privilegeType)
                    throws AccessDeniedException {
                checked.add(name);
                throw new AccessDeniedException();
            }
        };
        UserIdentity user = UserIdentity.createAnalyzedUserIdentWithIp("wh_user", "%");

        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(2);
        serializer.writeEofString("warehouse wh_secret");
        ConnectContext denied = initMockContext(mockChannel(serializer.toByteBuffer()),
                GlobalStateMgr.getCurrentState());
        denied.setCurrentUserIdentity(user);
        denied.setQualifiedUser("wh_user");
        Mockito.doNothing().when(denied).setCurrentWarehouse(Mockito.anyString());
        new ConnectProcessor(denied).processOnce();
        Assertions.assertEquals(MysqlCommand.COM_INIT_DB, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().isError());
        Assertions.assertTrue(myContext.getState().getErrorMessage().contains("USAGE"),
                myContext.getState().getErrorMessage());
        Assertions.assertEquals(List.of("wh_secret"), checked);
        Mockito.verify(denied, Mockito.never()).setCurrentWarehouse(Mockito.anyString());

        serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(2);
        serializer.writeEofString("warehouse default_warehouse");
        ConnectContext toDefault = initMockContext(mockChannel(serializer.toByteBuffer()),
                GlobalStateMgr.getCurrentState());
        toDefault.setCurrentUserIdentity(user);
        toDefault.setQualifiedUser("wh_user");
        Mockito.doNothing().when(toDefault).setCurrentWarehouse(Mockito.anyString());
        new ConnectProcessor(toDefault).processOnce();
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket,
                myContext.getState().getErrorMessage());
        Assertions.assertEquals(List.of("wh_secret"), checked);
        Mockito.verify(toDefault).setCurrentWarehouse(WarehouseManager.DEFAULT_WAREHOUSE_NAME);
    }

    @Test
    public void testInitWarehouse() throws IOException {
        ConnectContext ctx = initMockContext(mockChannel(initWarehousePacket), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_INIT_DB, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket);
    }

    @Test
    public void testChangeUser() throws IOException {
        new MockUp<MysqlProto>() {
            @Mock
            public boolean changeUser(ConnectContext context, ByteBuffer buffer) {
                return true;
            }
        };

        MysqlChannel channel = mockChannel(changeUserPacket);
        ConnectContext ctx = initMockContext(channel, GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_CHANGE_USER, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket);
        Assertions.assertFalse(myContext.isKilled());
        Mockito.verify(channel, Mockito.times(1)).sendAndFlush(Mockito.any(ByteBuffer.class));
    }

    private static ByteBuffer buildChangeUserPayload(String user, String password, String db) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(MysqlCommand.COM_CHANGE_USER.getCommandCode());
        serializer.writeNulTerminateString(user);
        byte[] authBytes = password.isEmpty() ? MysqlPassword.EMPTY_PASSWORD : password.getBytes(StandardCharsets.UTF_8);
        serializer.writeInt1(authBytes.length);
        serializer.writeBytes(authBytes);
        if (db != null) {
            serializer.writeNulTerminateString(db);
        } else {
            serializer.writeInt1(0);
        }
        serializer.writeInt2(33);
        serializer.writeNulTerminateString("");
        return serializer.toByteBuffer();
    }

    private static void assertMysqlErrPacket(ByteBuffer packet, int expectedCode, String expectedSqlState,
                                             String expectedMessagePart) {
        ByteBuffer view = packet.duplicate().order(ByteOrder.LITTLE_ENDIAN);
        Assertions.assertEquals((byte) 0xFF, view.get(), "Expected ERR packet header 0xFF");
        Assertions.assertEquals(expectedCode, Short.toUnsignedInt(view.getShort()));
        Assertions.assertEquals((byte) '#', view.get());
        byte[] sqlStateBytes = new byte[5];
        view.get(sqlStateBytes);
        Assertions.assertEquals(expectedSqlState, new String(sqlStateBytes, StandardCharsets.UTF_8));
        byte[] msgBytes = new byte[view.remaining()];
        view.get(msgBytes);
        String msg = new String(msgBytes, StandardCharsets.UTF_8);
        Assertions.assertTrue(msg.contains(expectedMessagePart), msg);
    }

    private static ConnectContext createRealChangeUserContext(MysqlChannel channel, UserIdentity userIdentity) {
        ConnectContext ctx = new ConnectContext(connection);
        Deencapsulation.setField(ctx, "mysqlChannel", channel);
        ctx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        ctx.setQualifiedUser(userIdentity.getUser());
        ctx.setCurrentUserIdentity(userIdentity);
        ctx.setCurrentRoleIds(Set.of(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setDatabase("testDb1");
        ctx.setCapability(MysqlCapability.DEFAULT_CAPABILITY);
        ctx.getSerializer().setCapability(MysqlCapability.DEFAULT_CAPABILITY);
        ctx.getAccessControlContext().setAuthenticationProvider(
                new PlainPasswordAuthenticationProvider(MysqlPassword.EMPTY_PASSWORD));
        return ctx;
    }

    @Test
    public void testChangeUserAuthFailureSendsSingleErrPacket() throws Exception {
        UserIdentity originalUser = UserIdentity.createAnalyzedUserIdentWithIp("u1", "%");
        for (boolean viaRequestPackage : new boolean[] {false, true}) {
            String targetUser = viaRequestPackage ? AuthenticationMgr.ROOT_USER : "u2";
            ByteBuffer payload = buildChangeUserPayload(targetUser, "wrong_password", "");
            MysqlChannel channel = mockChannel(payload);
            Mockito.when(channel.getRemoteIp()).thenReturn("127.0.0.1");
            ConnectContext ctx = createRealChangeUserContext(channel, originalUser);
            ctx.addWarning(new QueryWarning("Warning", "1265", "previous session warning"));
            ctx.setThreadLocalInfo();
            try {
                ConnectProcessor processor = new ConnectProcessor(ctx);
                if (viaRequestPackage) {
                    processor.processOnce(new RequestPackage(0, payload));
                } else {
                    processor.processOnce();
                }

                ArgumentCaptor<ByteBuffer> sent = ArgumentCaptor.forClass(ByteBuffer.class);
                Mockito.verify(channel, Mockito.times(1)).sendAndFlush(sent.capture());
                assertMysqlErrPacket(sent.getValue(), ErrorCode.ERR_AUTHENTICATION_FAIL.getCode(), "28000",
                        "Access denied for user '" + targetUser + "'");

                Assertions.assertTrue(ctx.getState().isError());
                Assertions.assertEquals(ErrorCode.ERR_AUTHENTICATION_FAIL, ctx.getState().getErrorCode());
                Assertions.assertEquals("u1", ctx.getQualifiedUser());
                Assertions.assertEquals(originalUser, ctx.getCurrentUserIdentity());
                Assertions.assertEquals("testDb1", ctx.getDatabase());
                Assertions.assertFalse(ctx.isKilled());
                Assertions.assertEquals(1, ctx.getWarnings().size());
                Assertions.assertEquals("Error", ctx.getWarnings().get(0).getLevel());
                Assertions.assertEquals(String.valueOf(ErrorCode.ERR_AUTHENTICATION_FAIL.getCode()),
                        ctx.getWarnings().get(0).getCode());
                Assertions.assertEquals(ctx.getState().getErrorMessage(), ctx.getWarnings().get(0).getMessage());

                // Follow-up command on the same connection stays in sync and sends one OK packet.
                Mockito.clearInvocations(channel);
                pingPacket.clear();
                Mockito.when(channel.fetchOnePacket()).thenReturn(pingPacket);
                if (viaRequestPackage) {
                    processor.processOnce(new RequestPackage(0, pingPacket));
                } else {
                    processor.processOnce();
                }
                ArgumentCaptor<ByteBuffer> followUp = ArgumentCaptor.forClass(ByteBuffer.class);
                Mockito.verify(channel, Mockito.times(1)).sendAndFlush(followUp.capture());
                Assertions.assertEquals((byte) 0x00, followUp.getValue().duplicate().get());
            } finally {
                ConnectContext.remove();
            }
        }
    }

    @Test
    public void testChangeUserOtherFailureBranchesSendSingleErrPacket() throws Exception {
        UserIdentity originalUser = UserIdentity.createAnalyzedUserIdentWithIp("u1", "%");

        // 1. Malformed COM_CHANGE_USER packet -> single ERR 1251 packet
        {
            MysqlSerializer malformed = MysqlSerializer.newInstance();
            malformed.writeInt1(MysqlCommand.COM_CHANGE_USER.getCommandCode());
            MysqlChannel channel = mockChannel(malformed.toByteBuffer());
            Mockito.when(channel.getRemoteIp()).thenReturn("127.0.0.1");
            ConnectContext ctx = createRealChangeUserContext(channel, originalUser);
            ctx.setThreadLocalInfo();
            try {
                new ConnectProcessor(ctx).processOnce(new RequestPackage(0, malformed.toByteBuffer()));
                ArgumentCaptor<ByteBuffer> sent = ArgumentCaptor.forClass(ByteBuffer.class);
                Mockito.verify(channel, Mockito.times(1)).sendAndFlush(sent.capture());
                assertMysqlErrPacket(sent.getValue(), ErrorCode.ERR_NOT_SUPPORTED_AUTH_MODE.getCode(), "08004",
                        "Client does not support authentication protocol");
                Assertions.assertTrue(ctx.getState().isError());
                Assertions.assertEquals("u1", ctx.getQualifiedUser());
            } finally {
                ConnectContext.remove();
            }
        }

        // 2. Database switch failure -> single ERR packet and rollback
        {
            ByteBuffer payload = buildChangeUserPayload(AuthenticationMgr.ROOT_USER, "", "no_such_db");
            MysqlChannel channel = mockChannel(payload);
            Mockito.when(channel.getRemoteIp()).thenReturn("127.0.0.1");
            ConnectContext ctx = createRealChangeUserContext(channel, originalUser);
            ctx.setThreadLocalInfo();
            try {
                new ConnectProcessor(ctx).processOnce(new RequestPackage(0, payload));
                ArgumentCaptor<ByteBuffer> sent = ArgumentCaptor.forClass(ByteBuffer.class);
                Mockito.verify(channel, Mockito.times(1)).sendAndFlush(sent.capture());
                assertMysqlErrPacket(sent.getValue(), ErrorCode.ERR_BAD_DB_ERROR.getCode(), "3F000",
                        "no_such_db");
                Assertions.assertTrue(ctx.getState().isError());
                Assertions.assertEquals("u1", ctx.getQualifiedUser());
                Assertions.assertEquals(originalUser, ctx.getCurrentUserIdentity());
                Assertions.assertEquals("testDb1", ctx.getDatabase());
            } finally {
                ConnectContext.remove();
            }
        }

        // 3. max_user_connections failure -> single ERR 1203 packet and rollback
        {
            new MockUp<ConnectScheduler>() {
                @Mock
                public Pair<Boolean, String> onUserChanged(ConnectContext context, String previousUser, String newUser) {
                    return Pair.create(false,
                            "User root already has more than 'max_user_connections' active connections");
                }
            };
            new MockUp<ExecuteEnv>() {
                @Mock
                public ConnectScheduler getScheduler() {
                    return new ConnectScheduler(1000);
                }
            };

            ByteBuffer payload = buildChangeUserPayload(AuthenticationMgr.ROOT_USER, "", "");
            MysqlChannel channel = mockChannel(payload);
            Mockito.when(channel.getRemoteIp()).thenReturn("127.0.0.1");
            ConnectContext ctx = createRealChangeUserContext(channel, originalUser);
            ctx.setThreadLocalInfo();
            try {
                new ConnectProcessor(ctx).processOnce(new RequestPackage(0, payload));
                ArgumentCaptor<ByteBuffer> sent = ArgumentCaptor.forClass(ByteBuffer.class);
                Mockito.verify(channel, Mockito.times(1)).sendAndFlush(sent.capture());
                assertMysqlErrPacket(sent.getValue(), ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS.getCode(), "42000",
                        "max_user_connections");
                Assertions.assertTrue(ctx.getState().isError());
                Assertions.assertEquals(ErrorCode.ERR_TOO_MANY_USER_CONNECTIONS, ctx.getState().getErrorCode());
                Assertions.assertEquals("u1", ctx.getQualifiedUser());
                Assertions.assertEquals(originalUser, ctx.getCurrentUserIdentity());
                Assertions.assertEquals("testDb1", ctx.getDatabase());
            } finally {
                ConnectContext.remove();
            }
        }
    }

    @Test
    public void testResetConnection() throws IOException {
        ConnectContext ctx = initMockContext(mockChannel(resetConnectionPacket), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_RESET_CONNECTION, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket);
        Assertions.assertFalse(myContext.isKilled());
    }

    // A pooled connection handed back out must not expose the previous unit of work's diagnostics:
    // statements that preserve the diagnostics area (SHOW, SET, transaction control) would
    // otherwise let the next user read them.
    @Test
    public void testResetConnectionClearsSessionWarnings() throws IOException {
        ConnectContext ctx = initMockContext(mockChannel(resetConnectionPacket), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Error", "1064", "leftover error from the previous session"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertEquals(MysqlCommand.COM_RESET_CONNECTION, myContext.getCommand());
        Assertions.assertTrue(ctx.getWarnings().isEmpty());
    }

    // COM_CHANGE_USER re-authenticates a different user on the same ConnectContext
    // (MysqlProto.changeUser mutates it in place) and then falls through to the reset path, so the
    // previous user's error text and load tracking URL must not survive into the new user's session.
    // changeUserPacket cannot authenticate against the test catalog, so stub a successful
    // change-user to reach handleResetConnection.
    @Test
    public void testChangeUserClearsSessionWarnings() throws IOException {
        new MockUp<MysqlProto>() {
            @Mock
            public boolean changeUser(ConnectContext context, ByteBuffer buffer) {
                return true;
            }
        };

        ConnectContext ctx = initMockContext(mockChannel(changeUserPacket), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265",
                "1 row(s) filtered or substituted to NULL during load; "
                        + "tracking_url=http://127.0.0.1:8040/api/_load_error_log?file=previous_user"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertEquals(MysqlCommand.COM_CHANGE_USER, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket);
        Assertions.assertTrue(ctx.getWarnings().isEmpty());
    }

    // A rejected COM_CHANGE_USER leaves the error on ctx.getState() for finalizeCommand() to send
    // and returns before resetConnectionSession() runs, so the error the client receives has to be
    // recorded on the way out of handleChangeUser.
    @Test
    public void testChangeUserFailureReplacesSessionWarnings() throws IOException {
        new MockUp<MysqlProto>() {
            @Mock
            public boolean changeUser(ConnectContext context, ByteBuffer buffer) {
                // Mirrors the real rejection paths: MysqlProto leaves the error on the state.
                context.getState().setError("Unknown database(no_such_db)");
                return false;
            }
        };

        MysqlChannel channel = mockChannel(changeUserPacket);
        ConnectContext ctx = initMockContext(channel, GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
        Mockito.verify(channel, Mockito.times(1)).sendAndFlush(Mockito.any(ByteBuffer.class));
    }

    @Test
    public void testPing() throws IOException {
        ConnectContext ctx = initMockContext(mockChannel(pingPacket), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_PING, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket);
        Assertions.assertFalse(myContext.isKilled());
    }

    @Test
    public void testPingLoop() throws IOException {
        ConnectContext ctx = initMockContext(mockChannel(pingPacket), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.loopForTest();
        Assertions.assertEquals(MysqlCommand.COM_PING, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlOkPacket);
        Assertions.assertFalse(myContext.isKilled());
    }

    @Test
    public void testQuery() throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(queryPacket), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        // Mock statement executor
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (mock, mockCtx) -> {
                    Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(statistics);
                })) {
            processor.processOnce();
            Assertions.assertEquals(MysqlCommand.COM_QUERY, myContext.getCommand());
        }
    }

    // Verify multi-statement query emits one after-audit per stmt when all stmts succeed.
    @Test
    public void testMultiStatementAuditPerStatement() throws Exception {
        ByteBuffer packet = createQueryPacket("select 1; select 2;");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        List<String> auditedSqls = new ArrayList<>();
        ConnectProcessor processor = new ConnectProcessor(ctx) {
            @Override
            public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                       String digestFromLeader) {
                auditedSqls.add(origStmt);
            }
        };
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute() {
            }

            @Mock
            public PQueryStatistics getQueryStatisticsForAuditLog() {
                return null;
            }
        };

        processor.processOnce();
        Assertions.assertEquals(2, auditedSqls.size());
        Assertions.assertFalse(auditedSqls.get(0).contains(";"));
        Assertions.assertFalse(auditedSqls.get(1).contains(";"));
    }

    @Test
    public void testCallerBoundQueryUsesCurrentStatementResourceGroup() throws Exception {
        ByteBuffer packet = createQueryPacket("select 1; select /*+ SET_VAR(resource_group = 'group_b') */ "
                + "lookup_string('default_catalog.db.dict', 'key', 'value');");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        List<String> childResourceGroups = new ArrayList<>();
        SimpleExecutor lookupExecutor = new SimpleExecutor("testLookup", TResultSinkType.MYSQL_PROTOCAL) {
            @Override
            public List<TResultBatch> executeDQL(String sql, ConnectContext childContext) {
                childResourceGroups.add(childContext.getSessionVariable().getResourceGroup());
                return List.of();
            }
        };
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute(Invocation invocation) throws Exception {
                StmtExecutor stmtExecutor = invocation.getInvokedInstance();
                if (stmtExecutor.getParsedStmt().getOrigStmt().idx == 0) {
                    // Simulate the resource group resolved by the first statement's coordinator.
                    ctx.setResourceGroup(new TWorkGroup().setName("group_a"));
                    return;
                }

                SessionVariable originalVariables = ctx.getSessionVariable();
                try {
                    stmtExecutor.processQueryScopeHint();
                    // Capture the internal query context without running the lookup on a BE.
                    lookupExecutor.executeDQLAsCaller("select 1", 30, ctx);
                } finally {
                    ctx.setSessionVariable(originalVariables);
                }
            }

            @Mock
            public PQueryStatistics getQueryStatisticsForAuditLog() {
                return null;
            }
        };

        new ConnectProcessor(ctx).processOnce();

        Assertions.assertFalse(ctx.getState().isError(), ctx.getState().getErrorMessage());
        Assertions.assertEquals(List.of("group_b"), childResourceGroups);
    }

    // Verify multi-statement query stops on the first failed stmt and only audits executed stmts.
    @Test
    public void testMultiStatementAuditStopsAfterFailure() throws Exception {
        ByteBuffer packet = createQueryPacket("select 1; select 2; select 3;");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        List<String> auditRecords = new ArrayList<>();
        ConnectProcessor processor = new ConnectProcessor(ctx) {
            @Override
            public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                       String digestFromLeader) {
                auditRecords.add(ctx.getState().toString() + ":" + origStmt);
            }
        };
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute(Invocation invocation) throws Exception {
                StmtExecutor stmtExecutor = (StmtExecutor) invocation.getInvokedInstance();
                int stmtIdx = stmtExecutor.getParsedStmt().getOrigStmt().idx;
                if (stmtIdx == 1) {
                    throw new IOException("mock stmt failure");
                }
            }

            @Mock
            public PQueryStatistics getQueryStatisticsForAuditLog() {
                return null;
            }
        };

        processor.processOnce();
        Assertions.assertEquals(2, auditRecords.size());
        Assertions.assertTrue(auditRecords.get(0).startsWith("OK:"));
        Assertions.assertTrue(auditRecords.get(1).startsWith("ERR:"));
        Assertions.assertFalse(auditRecords.get(0).contains(";"));
        Assertions.assertFalse(auditRecords.get(1).contains("; select 3"));
    }

    // Verify parse failure still records a single audit entry with the original raw SQL.
    @Test
    public void testParseFailureAuditsOriginalSql() throws Exception {
        ByteBuffer packet = createQueryPacket("select from");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        List<String> auditRecords = new ArrayList<>();
        ConnectProcessor processor = new ConnectProcessor(ctx) {
            @Override
            public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                       String digestFromLeader) {
                auditRecords.add(ctx.getState().toString() + ":" + origStmt);
            }
        };

        processor.processOnce();
        Assertions.assertEquals(1, auditRecords.size());
        Assertions.assertTrue(auditRecords.get(0).startsWith("ERR:"));
        Assertions.assertEquals("ERR:select from", auditRecords.get(0));
    }

    // Verify a parse failure replaces the previous statement's diagnostics with its own error:
    // the statement never reaches StmtExecutor.execute() (which normally clears the buffer and
    // records the failure), so without the explicit handling in handleQuery, SHOW WARNINGS would
    // return stale entries after a syntax error and SHOW ERRORS would not return the error.
    @Test
    public void testParseFailureReplacesSessionWarnings() throws Exception {
        ByteBuffer packet = createQueryPacket("select from");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
    }

    // Verify a pre-execution rejection (here: the per-statement authentication re-check in
    // validateStmtBeforeExecution) replaces the previous statement's diagnostics the same way a
    // parse failure does: the statement parses fine but never reaches StmtExecutor.execute(), so
    // without recording in the rejection path SHOW WARNINGS would return stale entries.
    @Test
    public void testPreExecutionRejectionReplacesSessionWarnings() throws Exception {
        ByteBuffer packet = createQueryPacket("select 1");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));
        Mockito.doReturn(null).when(ctx).getAuthenticationProvider();
        // ErrorReport.report writes the error message through the thread-local ConnectContext.
        ctx.setThreadLocalInfo();

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
    }

    // Verify the per-statement authentication re-check failure (AuthenticationException from
    // checkLoginSuccess) replaces the previous statement's diagnostics like the other
    // pre-execution rejections.
    @Test
    public void testAuthenticationExceptionReplacesSessionWarnings() throws Exception {
        ByteBuffer packet = createQueryPacket("select 1");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));
        AuthenticationProvider provider = Mockito.mock(AuthenticationProvider.class);
        Mockito.doThrow(new AuthenticationException("mock: login revoked"))
                .when(provider).checkLoginSuccess(Mockito.anyInt(), Mockito.any());
        Mockito.doReturn(provider).when(ctx).getAuthenticationProvider();
        // ErrorReport.report writes the error message through the thread-local ConnectContext.
        ctx.setThreadLocalInfo();

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
    }

    // Verify a COM_STMT_EXECUTE that fails before reaching StmtExecutor.execute() (here: unknown
    // prepared statement id) replaces the previous statement's diagnostics with its own error,
    // matching the COM_QUERY pre-execution contract.
    @Test
    public void testExecuteUnknownPreparedStmtReplacesSessionWarnings() throws Exception {
        ByteBuffer packet = createExecutePacket(42, new ArrayList<>());
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
    }

    // A COM_QUERY statement can also fail after its StmtExecutor has been constructed but before
    // execute() is entered. execute() owns the diagnostics area, so this window must record the
    // failure too. The executor field cannot decide that: it is already assigned here.
    @Test
    public void testQueryFailureAfterExecutorCreatedReplacesSessionWarnings() throws Exception {
        new MockUp<StmtExecutor>() {
            @Mock
            public void addRunningQueryDetail(StatementBase parsedStmt) {
                throw new IllegalStateException("mock: failed after executor creation, before execute");
            }
        };

        ByteBuffer packet = createQueryPacket("select 1");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
    }

    // The same window on the COM_STMT_EXECUTE path: a prepared statement that fails between
    // executor creation and execute() must also replace the previous statement's diagnostics.
    @Test
    public void testExecuteFailureAfterExecutorCreatedReplacesSessionWarnings() throws Exception {
        boolean oldAuditStmtBeforeExecute = Config.audit_stmt_before_execute;
        Config.audit_stmt_before_execute = true;
        try {
            ByteBuffer executePacket = createExecutePacket(1, new ArrayList<>());
            ConnectContext ctx = initMockContext(mockChannel(executePacket), GlobalStateMgr.getCurrentState());

            PrepareStmt prepareStmt = createMockPrepareStmt("SELECT 1 + 2");
            ctx.putPreparedStmt("1", new PrepareStmtContext(prepareStmt, ctx, null));
            ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));

            ConnectProcessor processor = new ConnectProcessor(ctx) {
                @Override
                public void auditBeforeExec(String origStmt, StatementBase parsedStmt) {
                    throw new IllegalStateException("mock: failed after executor creation, before execute");
                }
            };
            processor.processOnce();

            Assertions.assertTrue(ctx.getState().isError());
            Assertions.assertEquals(1, ctx.getWarnings().size());
            QueryWarning diagnostic = ctx.getWarnings().get(0);
            Assertions.assertEquals("Error", diagnostic.getLevel());
            Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
        } finally {
            Config.audit_stmt_before_execute = oldAuditStmtBeforeExecute;
        }
    }

    // A client that switches database with COM_INIT_DB instead of a USE statement never builds a
    // StmtExecutor, so nothing would clear the diagnostics area and the previous statement's
    // warnings would stay visible after the switch.
    @Test
    public void testInitDbClearsSessionWarnings() throws IOException {
        ConnectContext ctx = initMockContext(mockChannel(initDbPacket), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertEquals(MysqlCommand.COM_INIT_DB, myContext.getCommand());
        Assertions.assertFalse(ctx.getState().isError());
        Assertions.assertTrue(ctx.getWarnings().isEmpty());
    }

    // A failing COM_INIT_DB answers with an ERR packet, so SHOW ERRORS has to report that error
    // rather than the previous statement's diagnostics.
    @Test
    public void testInitDbFailureReplacesSessionWarnings() throws IOException {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(MysqlCommand.COM_INIT_DB.getCommandCode());
        serializer.writeEofString("db_that_does_not_exist");

        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(AuthenticationMgr.ROOT_USER);
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
    }

    // COM_FIELD_LIST is the other command answered without a StmtExecutor that can report an error
    // of its own, so it follows the same contract.
    @Test
    public void testFieldListFailureReplacesSessionWarnings() throws Exception {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(MysqlCommand.COM_FIELD_LIST.getCommandCode());
        serializer.writeNulTerminateString("");
        serializer.writeEofString("");

        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertEquals(MysqlCommand.COM_FIELD_LIST, myContext.getCommand());
        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
    }

    // A command code the dispatcher does not implement is rejected with an ERR packet before any
    // statement handling, and must replace the diagnostics area like the handled commands do.
    @Test
    public void testUnsupportedCommandReplacesSessionWarnings() throws IOException {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(MysqlCommand.COM_CREATE_DB.getCommandCode());
        serializer.writeEofString("");

        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
    }

    // A command code that maps to no MysqlCommand is rejected before the dispatch switch is even
    // reached, which is the other path that answers with an ERR packet and no StmtExecutor.
    @Test
    public void testUnknownCommandCodeReplacesSessionWarnings() throws IOException {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(100);
        serializer.writeEofString("");

        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()), GlobalStateMgr.getCurrentState());
        ctx.addWarning(new QueryWarning("Warning", "1265", "left over from the previous statement"));
        // ErrorReport.report writes the error code through the thread-local ConnectContext.
        ctx.setThreadLocalInfo();

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        Assertions.assertTrue(ctx.getState().isError());
        Assertions.assertEquals(1, ctx.getWarnings().size());
        QueryWarning diagnostic = ctx.getWarnings().get(0);
        Assertions.assertEquals("Error", diagnostic.getLevel());
        Assertions.assertEquals(ctx.getState().getErrorMessage(), diagnostic.getMessage());
    }

    // Verify LargeInPredicate retry is scoped to the failing stmt instead of replaying previous stmts.
    @Test
    public void testMultiStatementLargeInPredicateRetriesCurrentStmtOnly() throws Exception {
        ByteBuffer packet = createQueryPacket("select 1; select 2; select 3;");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        List<String> auditRecords = new ArrayList<>();
        int[] executeCounts = new int[3];
        ConnectProcessor processor = new ConnectProcessor(ctx) {
            @Override
            public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                       String digestFromLeader) {
                auditRecords.add(ctx.getState().toString() + ":" + origStmt);
            }
        };
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute(Invocation invocation) throws Exception {
                StmtExecutor stmtExecutor = (StmtExecutor) invocation.getInvokedInstance();
                int stmtIdx = stmtExecutor.getParsedStmt().getOrigStmt().idx;
                executeCounts[stmtIdx]++;
                if (stmtIdx == 1 && executeCounts[stmtIdx] == 1) {
                    throw new LargeInPredicateException("mock large in predicate retry");
                }
            }

            @Mock
            public PQueryStatistics getQueryStatisticsForAuditLog() {
                return null;
            }
        };

        processor.processOnce();
        Assertions.assertArrayEquals(new int[] {1, 2, 1}, executeCounts);
        Assertions.assertEquals(3, auditRecords.size());
        Assertions.assertTrue(auditRecords.get(0).startsWith("OK:"));
        Assertions.assertTrue(auditRecords.get(1).startsWith("OK:"));
        Assertions.assertTrue(auditRecords.get(2).startsWith("OK:"));
        Assertions.assertFalse(auditRecords.get(0).contains(";"));
        Assertions.assertFalse(auditRecords.get(1).contains(";"));
        Assertions.assertFalse(auditRecords.get(2).contains(";"));
    }

    // Verify a stmt that still fails after LargeInPredicate retry is audited once and stops later stmts.
    @Test
    public void testMultiStatementLargeInPredicateRetryStopsAfterRetriedStmtFailure() throws Exception {
        ByteBuffer packet = createQueryPacket("select 1; select 2; select 3;");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        List<String> auditRecords = new ArrayList<>();
        int[] executeCounts = new int[3];
        ConnectProcessor processor = new ConnectProcessor(ctx) {
            @Override
            public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                       String digestFromLeader) {
                auditRecords.add(ctx.getState().toString() + ":" + origStmt);
            }
        };
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute(Invocation invocation) throws Exception {
                StmtExecutor stmtExecutor = (StmtExecutor) invocation.getInvokedInstance();
                int stmtIdx = stmtExecutor.getParsedStmt().getOrigStmt().idx;
                executeCounts[stmtIdx]++;
                if (stmtIdx == 1) {
                    if (executeCounts[stmtIdx] == 1) {
                        throw new LargeInPredicateException("mock large in predicate retry");
                    }
                    throw new IOException("mock stmt failure after retry");
                }
            }

            @Mock
            public PQueryStatistics getQueryStatisticsForAuditLog() {
                return null;
            }
        };

        processor.processOnce();
        Assertions.assertArrayEquals(new int[] {1, 2, 0}, executeCounts);
        Assertions.assertEquals(2, auditRecords.size());
        Assertions.assertTrue(auditRecords.get(0).startsWith("OK:"));
        Assertions.assertTrue(auditRecords.get(1).startsWith("ERR:"));
        Assertions.assertFalse(auditRecords.get(0).contains(";"));
        Assertions.assertFalse(auditRecords.get(1).contains("; select 3"));
    }

    // Verify before/after audit hooks both fire once per stmt for successful multi-statement execution.
    @Test
    public void testMultiStatementAuditBeforeAndAfterPerStatement() throws Exception {
        boolean oldAuditStmtBeforeExecute = Config.audit_stmt_before_execute;
        Config.audit_stmt_before_execute = true;
        try {
            ByteBuffer packet = createQueryPacket("select 1; select 2;");
            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            List<String> auditRecords = new ArrayList<>();
            ConnectProcessor processor = new ConnectProcessor(ctx) {
                @Override
                public void auditBeforeExec(String origStmt, StatementBase parsedStmt) {
                    auditRecords.add("BEFORE:" + parsedStmt.getOrigStmt().idx + ":" + origStmt);
                }

                @Override
                public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                           String digestFromLeader) {
                    auditRecords.add("AFTER:" + parsedStmt.getOrigStmt().idx + ":" + ctx.getState().toString()
                            + ":" + origStmt);
                }
            };
            new MockUp<StmtExecutor>() {
                @Mock
                public void execute() {
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();
            Assertions.assertEquals(4, auditRecords.size());
            Assertions.assertTrue(auditRecords.get(0).startsWith("BEFORE:0:"));
            Assertions.assertTrue(auditRecords.get(1).startsWith("AFTER:0:OK:"));
            Assertions.assertTrue(auditRecords.get(2).startsWith("BEFORE:1:"));
            Assertions.assertTrue(auditRecords.get(3).startsWith("AFTER:1:OK:"));
            Assertions.assertFalse(auditRecords.get(0).contains(";"));
            Assertions.assertFalse(auditRecords.get(1).contains(";"));
            Assertions.assertFalse(auditRecords.get(2).contains(";"));
            Assertions.assertFalse(auditRecords.get(3).contains(";"));
        } finally {
            Config.audit_stmt_before_execute = oldAuditStmtBeforeExecute;
        }
    }

    // Verify before/after audit hooks stop after the first failing stmt in a multi-statement request.
    @Test
    public void testMultiStatementAuditBeforeAndAfterStopsAfterFailure() throws Exception {
        boolean oldAuditStmtBeforeExecute = Config.audit_stmt_before_execute;
        Config.audit_stmt_before_execute = true;
        try {
            ByteBuffer packet = createQueryPacket("select 1; select 2; select 3;");
            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            List<String> auditRecords = new ArrayList<>();
            ConnectProcessor processor = new ConnectProcessor(ctx) {
                @Override
                public void auditBeforeExec(String origStmt, StatementBase parsedStmt) {
                    auditRecords.add("BEFORE:" + parsedStmt.getOrigStmt().idx + ":" + origStmt);
                }

                @Override
                public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                           String digestFromLeader) {
                    auditRecords.add("AFTER:" + parsedStmt.getOrigStmt().idx + ":" + ctx.getState().toString()
                            + ":" + origStmt);
                }
            };
            new MockUp<StmtExecutor>() {
                @Mock
                public void execute(Invocation invocation) throws Exception {
                    StmtExecutor stmtExecutor = (StmtExecutor) invocation.getInvokedInstance();
                    if (stmtExecutor.getParsedStmt().getOrigStmt().idx == 1) {
                        throw new IOException("mock stmt failure");
                    }
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();
            Assertions.assertEquals(4, auditRecords.size());
            Assertions.assertTrue(auditRecords.get(0).startsWith("BEFORE:0:"));
            Assertions.assertTrue(auditRecords.get(1).startsWith("AFTER:0:OK:"));
            Assertions.assertTrue(auditRecords.get(2).startsWith("BEFORE:1:"));
            Assertions.assertTrue(auditRecords.get(3).startsWith("AFTER:1:ERR:"));
            Assertions.assertFalse(auditRecords.get(0).contains(";"));
            Assertions.assertFalse(auditRecords.get(1).contains(";"));
            Assertions.assertFalse(auditRecords.get(2).contains(";"));
            Assertions.assertFalse(auditRecords.get(3).contains("; select 3"));
        } finally {
            Config.audit_stmt_before_execute = oldAuditStmtBeforeExecute;
        }
    }

    // Verify stmt-level retry does not emit duplicated BEFORE audit entries for the retried stmt.
    @Test
    public void testMultiStatementAuditBeforeExecOnlyOnceWhenStmtRetries() throws Exception {
        boolean oldAuditStmtBeforeExecute = Config.audit_stmt_before_execute;
        Config.audit_stmt_before_execute = true;
        try {
            ByteBuffer packet = createQueryPacket("select 1; select 2; select 3;");
            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            List<String> auditRecords = new ArrayList<>();
            int[] executeCounts = new int[3];
            ConnectProcessor processor = new ConnectProcessor(ctx) {
                @Override
                public void auditBeforeExec(String origStmt, StatementBase parsedStmt) {
                    auditRecords.add("BEFORE:" + parsedStmt.getOrigStmt().idx + ":" + origStmt);
                }

                @Override
                public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                           String digestFromLeader) {
                    auditRecords.add("AFTER:" + parsedStmt.getOrigStmt().idx + ":" + ctx.getState().toString()
                            + ":" + origStmt);
                }
            };
            new MockUp<StmtExecutor>() {
                @Mock
                public void execute(Invocation invocation) throws Exception {
                    StmtExecutor stmtExecutor = (StmtExecutor) invocation.getInvokedInstance();
                    int stmtIdx = stmtExecutor.getParsedStmt().getOrigStmt().idx;
                    executeCounts[stmtIdx]++;
                    if (stmtIdx == 1 && executeCounts[stmtIdx] == 1) {
                        throw new LargeInPredicateException("mock large in predicate retry");
                    }
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();
            Assertions.assertArrayEquals(new int[] {1, 2, 1}, executeCounts);
            Assertions.assertEquals(6, auditRecords.size());
            Assertions.assertTrue(auditRecords.get(0).startsWith("BEFORE:0:"));
            Assertions.assertTrue(auditRecords.get(1).startsWith("AFTER:0:OK:"));
            Assertions.assertTrue(auditRecords.get(2).startsWith("BEFORE:1:"));
            Assertions.assertTrue(auditRecords.get(3).startsWith("AFTER:1:OK:"));
            Assertions.assertTrue(auditRecords.get(4).startsWith("BEFORE:2:"));
            Assertions.assertTrue(auditRecords.get(5).startsWith("AFTER:2:OK:"));
        } finally {
            Config.audit_stmt_before_execute = oldAuditStmtBeforeExecute;
        }
    }

    // Verify validation failure before executor.execute still audits the failing stmt.
    @Test
    public void testMultiStatementPreExecutionFailureAuditsFailedStmt() throws Exception {
        ByteBuffer packet = createQueryPacket("select 1; select 2; select 3;");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        ctx.setTxnId(1);
        List<String> auditRecords = new ArrayList<>();
        int[] executeCounts = new int[3];
        ConnectProcessor processor = new ConnectProcessor(ctx) {
            @Override
            public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                       String digestFromLeader) {
                auditRecords.add(ctx.getState().toString() + ":" + origStmt);
            }
        };
        new MockUp<ExplicitTxnStatementValidator>() {
            @Mock
            public void validate(StatementBase statement, ConnectContext context) {
                if (statement.getOrigStmt().idx == 1) {
                    throw new SemanticException("mock pre execution failure");
                }
            }
        };
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute(Invocation invocation) {
                StmtExecutor stmtExecutor = (StmtExecutor) invocation.getInvokedInstance();
                executeCounts[stmtExecutor.getParsedStmt().getOrigStmt().idx]++;
            }

            @Mock
            public PQueryStatistics getQueryStatisticsForAuditLog() {
                return null;
            }
        };

        processor.processOnce();
        Assertions.assertArrayEquals(new int[] {1, 0, 0}, executeCounts);
        Assertions.assertEquals(2, auditRecords.size());
        Assertions.assertTrue(auditRecords.get(0).startsWith("OK:"));
        Assertions.assertTrue(auditRecords.get(1).startsWith("ERR:"));
        Assertions.assertFalse(auditRecords.get(0).contains(";"));
        Assertions.assertFalse(auditRecords.get(1).contains("; select 3"));
    }

    // Verify validation failure before execution still gets both BEFORE and AFTER audit records.
    @Test
    public void testMultiStatementPreExecutionFailureHasBeforeAndAfterAudit() throws Exception {
        boolean oldAuditStmtBeforeExecute = Config.audit_stmt_before_execute;
        Config.audit_stmt_before_execute = true;
        try {
            ByteBuffer packet = createQueryPacket("select 1; select 2; select 3;");
            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            ctx.setTxnId(1);
            List<String> auditRecords = new ArrayList<>();
            ConnectProcessor processor = new ConnectProcessor(ctx) {
                @Override
                public void auditBeforeExec(String origStmt, StatementBase parsedStmt) {
                    auditRecords.add("BEFORE:" + parsedStmt.getOrigStmt().idx + ":" + origStmt);
                }

                @Override
                public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                           String digestFromLeader) {
                    auditRecords.add("AFTER:" + parsedStmt.getOrigStmt().idx + ":" + ctx.getState().toString()
                            + ":" + origStmt);
                }
            };
            new MockUp<ExplicitTxnStatementValidator>() {
                @Mock
                public void validate(StatementBase statement, ConnectContext context) {
                    if (statement.getOrigStmt().idx == 1) {
                        throw new SemanticException("mock pre execution failure");
                    }
                }
            };
            new MockUp<StmtExecutor>() {
                @Mock
                public void execute() {
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();
            Assertions.assertEquals(4, auditRecords.size());
            Assertions.assertTrue(auditRecords.get(0).startsWith("BEFORE:0:"));
            Assertions.assertTrue(auditRecords.get(1).startsWith("AFTER:0:OK:"));
            Assertions.assertTrue(auditRecords.get(2).startsWith("BEFORE:1:"));
            Assertions.assertTrue(auditRecords.get(3).startsWith("AFTER:1:ERR:"));
        } finally {
            Config.audit_stmt_before_execute = oldAuditStmtBeforeExecute;
        }
    }

    // Verify non-Exception Throwable from stmt execution still produces one failure audit for the current stmt.
    @Test
    public void testMultiStatementThrowableFailureStillAuditsFailedStmt() throws Exception {
        ByteBuffer packet = createQueryPacket("select 1; select 2; select 3;");
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
        List<String> auditRecords = new ArrayList<>();
        int[] executeCounts = new int[3];
        ConnectProcessor processor = new ConnectProcessor(ctx) {
            @Override
            public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                       String digestFromLeader) {
                auditRecords.add(ctx.getState().toString() + ":" + origStmt);
            }
        };
        new MockUp<StmtExecutor>() {
            @Mock
            public void execute(Invocation invocation) {
                StmtExecutor stmtExecutor = (StmtExecutor) invocation.getInvokedInstance();
                int stmtIdx = stmtExecutor.getParsedStmt().getOrigStmt().idx;
                executeCounts[stmtIdx]++;
                if (stmtIdx == 1) {
                    throw new AssertionError("mock throwable failure");
                }
            }

            @Mock
            public PQueryStatistics getQueryStatisticsForAuditLog() {
                return null;
            }
        };

        processor.processOnce();
        Assertions.assertArrayEquals(new int[] {1, 1, 0}, executeCounts);
        Assertions.assertEquals(2, auditRecords.size());
        Assertions.assertTrue(auditRecords.get(0).startsWith("OK:"));
        Assertions.assertTrue(auditRecords.get(1).startsWith("ERR:"));
        Assertions.assertFalse(auditRecords.get(0).contains(";"));
        Assertions.assertFalse(auditRecords.get(1).contains("; select 3"));
    }

    // Verify query detail records one running and one finished entry per stmt in successful multi-statement execution.
    @Test
    public void testQueryDetailForMultiStatement() throws Exception {
        boolean enableCollectQueryDetail = Config.enable_collect_query_detail_info;
        Config.enable_collect_query_detail_info = true;
        QueryDetailQueue.TOTAL_QUERIES.clear();
        try {
            ByteBuffer packet = createQueryPacket("select 1; select 2;");
            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            ConnectProcessor processor = new ConnectProcessor(ctx);

            new MockUp<StmtExecutor>() {
                @Mock
                public void execute() {
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();

            List<QueryDetail> details = QueryDetailQueue.getQueryDetailsAfterTime(0);
            int runningCount = 0;
            int finishedCount = 0;
            for (QueryDetail detail : details) {
                if (detail.getState() == QueryDetail.QueryMemState.RUNNING) {
                    runningCount++;
                    Assertions.assertFalse(detail.getSql().contains(";"));
                } else if (detail.getState() == QueryDetail.QueryMemState.FINISHED) {
                    finishedCount++;
                    Assertions.assertFalse(detail.getSql().contains(";"));
                }
            }
            Assertions.assertEquals(4, details.size());
            Assertions.assertEquals(2, runningCount);
            Assertions.assertEquals(2, finishedCount);
        } finally {
            Config.enable_collect_query_detail_info = enableCollectQueryDetail;
            QueryDetailQueue.TOTAL_QUERIES.clear();
        }
    }

    // Verify query detail only contains executed stmts and marks the failed stmt as FAILED.
    @Test
    public void testQueryDetailForMultiStatementStopsAfterFailure() throws Exception {
        boolean enableCollectQueryDetail = Config.enable_collect_query_detail_info;
        Config.enable_collect_query_detail_info = true;
        QueryDetailQueue.TOTAL_QUERIES.clear();
        try {
            ByteBuffer packet = createQueryPacket("select 1; select 2; select 3;");
            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            ConnectProcessor processor = new ConnectProcessor(ctx);

            new MockUp<StmtExecutor>() {
                @Mock
                public void execute(Invocation invocation) throws Exception {
                    StmtExecutor stmtExecutor = (StmtExecutor) invocation.getInvokedInstance();
                    if (stmtExecutor.getParsedStmt().getOrigStmt().idx == 1) {
                        throw new IOException("mock stmt failure");
                    }
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();

            List<QueryDetail> details = QueryDetailQueue.getQueryDetailsAfterTime(0);
            int runningCount = 0;
            int finishedCount = 0;
            int failedCount = 0;
            for (QueryDetail detail : details) {
                if (detail.getState() == QueryDetail.QueryMemState.RUNNING) {
                    runningCount++;
                } else if (detail.getState() == QueryDetail.QueryMemState.FINISHED) {
                    finishedCount++;
                } else if (detail.getState() == QueryDetail.QueryMemState.FAILED) {
                    failedCount++;
                }
                Assertions.assertFalse(detail.getSql().contains(";"));
                Assertions.assertFalse(detail.getSql().contains("select 3"));
            }
            Assertions.assertEquals(4, details.size());
            Assertions.assertEquals(2, runningCount);
            Assertions.assertEquals(1, finishedCount);
            Assertions.assertEquals(1, failedCount);
        } finally {
            Config.enable_collect_query_detail_info = enableCollectQueryDetail;
            QueryDetailQueue.TOTAL_QUERIES.clear();
        }
    }

    // Verify stmt retry reuses the same stmt identity so query detail does not duplicate running entries.
    @Test
    public void testQueryDetailForMultiStatementRetryDoesNotDuplicateRunning() throws Exception {
        boolean enableCollectQueryDetail = Config.enable_collect_query_detail_info;
        Config.enable_collect_query_detail_info = true;
        QueryDetailQueue.TOTAL_QUERIES.clear();
        try {
            ByteBuffer packet = createQueryPacket("select 1; select 2;");
            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            ConnectProcessor processor = new ConnectProcessor(ctx);
            int[] executeCounts = new int[2];
            List<String> retriedStmtQueryIds = new ArrayList<>();

            new MockUp<StmtExecutor>() {
                @Mock
                public void execute(Invocation invocation) throws Exception {
                    StmtExecutor stmtExecutor = (StmtExecutor) invocation.getInvokedInstance();
                    int stmtIdx = stmtExecutor.getParsedStmt().getOrigStmt().idx;
                    executeCounts[stmtIdx]++;
                    if (stmtIdx == 1) {
                        retriedStmtQueryIds.add(ctx.getQueryId().toString());
                    }
                    if (stmtIdx == 1 && executeCounts[stmtIdx] == 1) {
                        throw new LargeInPredicateException("mock large in predicate retry");
                    }
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();

            List<QueryDetail> details = QueryDetailQueue.getQueryDetailsAfterTime(0);
            int runningCount = 0;
            int finishedCount = 0;
            for (QueryDetail detail : details) {
                if (detail.getState() == QueryDetail.QueryMemState.RUNNING) {
                    runningCount++;
                } else if (detail.getState() == QueryDetail.QueryMemState.FINISHED) {
                    finishedCount++;
                }
                Assertions.assertFalse(detail.getSql().contains(";"));
            }
            Assertions.assertArrayEquals(new int[] {1, 2}, executeCounts);
            Assertions.assertEquals(2, retriedStmtQueryIds.size());
            Assertions.assertEquals(retriedStmtQueryIds.get(0), retriedStmtQueryIds.get(1));
            Assertions.assertEquals(4, details.size());
            Assertions.assertEquals(2, runningCount);
            Assertions.assertEquals(2, finishedCount);
        } finally {
            Config.enable_collect_query_detail_info = enableCollectQueryDetail;
            QueryDetailQueue.TOTAL_QUERIES.clear();
        }
    }

    // Verify single-statement query detail keeps the original SQL text instead of formatted stmt SQL.
    @Test
    public void testSingleStatementQueryDetailKeepsOriginalSql() throws Exception {
        boolean enableCollectQueryDetail = Config.enable_collect_query_detail_info;
        Config.enable_collect_query_detail_info = true;
        QueryDetailQueue.TOTAL_QUERIES.clear();
        try {
            ByteBuffer packet = createQueryPacket("select 1 /*keep*/");
            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            ConnectProcessor processor = new ConnectProcessor(ctx);

            new MockUp<StmtExecutor>() {
                @Mock
                public void execute() {
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();

            List<QueryDetail> details = QueryDetailQueue.getQueryDetailsAfterTime(0);
            Assertions.assertFalse(details.isEmpty());
            Assertions.assertTrue(details.get(0).getSql().contains("/*keep*/"));
        } finally {
            Config.enable_collect_query_detail_info = enableCollectQueryDetail;
            QueryDetailQueue.TOTAL_QUERIES.clear();
        }
    }

    @Test
    public void testQueryAuditRelations() throws Exception {
        auditBuilder.reset();
        starRocksAssert.withView("create or replace view relation_view_cp as select v1 from testTable1");

        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(3);
        serializer.writeEofString("select rv.v1 from relation_view_cp rv "
                + "join (select v1 from testTable1) sq on rv.v1 = sq.v1 "
                + "join relation_view_cp rv2 on rv2.v1 = sq.v1");
        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.setQualifiedUser(UserIdentity.ROOT.getUser());
        myContext.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
        myContext.setDatabase("testDb1");

        ConnectProcessor processor = new ConnectProcessor(ctx);
        new MockUp<StmtExecutor>() {
            @Mock
            public PQueryStatistics getQueryStatisticsForAuditLog() {
                return statistics;
            }
        };

        processor.processOnce();
        AuditEvent auditEvent = ctx.getAuditEventBuilder().build();
        Assertions.assertEquals(Arrays.asList(
                qualifiedRelationName("testDb1", "relation_view_cp"),
                qualifiedRelationName("testDb1", "testTable1")),
                auditEvent.queriedRelations);
    }

    // ErrorCode only carries a coarse category, so a failure must also record the message.
    @Test
    public void testAuditRecordsErrorMessageOnFailure() throws Exception {
        auditBuilder.reset();

        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(3);
        serializer.writeEofString("select * from no_such_table_post1799");
        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        myContext.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
        myContext.setDatabase("testDb1");

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        AuditEvent auditEvent = ctx.getAuditEventBuilder().build();
        Assertions.assertEquals(QueryState.MysqlStateType.ERR.name(), auditEvent.state);
        Assertions.assertEquals(AuditEvent.normalizeErrorMessage(myContext.getState().getErrorMessage()),
                auditEvent.errorMessage, "the audit event must carry the message the client received");
        Assertions.assertTrue(auditEvent.errorMessage.contains("no_such_table_post1799"),
                "unexpected message: " + auditEvent.errorMessage);
    }

    // A parser error quotes the offending token with no key beside it, so a credential in it can no
    // longer be recognised - the audited statement is redacted while the message would not be.
    @Test
    public void testAuditedErrorMessageDropsMessageWhenStatementCarriesCredentials() {
        String stmt = "CREATE EXTERNAL CATALOG c PROPERTIES (\"aws.s3.secret_key\" = AKIA123SECRET)";
        String message = "Getting syntax error at line 1, column 60. Detail message: Unexpected input "
                + "'AKIA123SECRET', the most similar input is {SINGLE_QUOTED_TEXT, DOUBLE_QUOTED_TEXT}.";
        Assertions.assertEquals("", ConnectProcessor.auditedErrorMessage(message, stmt));

        // A statement without credentials keeps its message.
        String plain = "SELECT * FROM no_such_table";
        Assertions.assertEquals("Unknown table 'no_such_table'.",
                ConnectProcessor.auditedErrorMessage("Unknown table 'no_such_table'.", plain));

        // Nothing to record for a successful statement, and nothing when SQL auditing is off.
        Assertions.assertEquals("", ConnectProcessor.auditedErrorMessage("", plain));
        Assertions.assertEquals("", ConnectProcessor.auditedErrorMessage(null, plain));
        boolean original = Config.enable_audit_sql;
        try {
            Config.enable_audit_sql = false;
            Assertions.assertEquals("", ConnectProcessor.auditedErrorMessage("Unknown table 'x'.", plain));
        } finally {
            Config.enable_audit_sql = original;
        }
    }

    // The message quotes the statement that enable_audit_sql=false withholds.
    @Test
    public void testAuditOmitsErrorMessageWhenSqlAuditDisabled() throws Exception {
        auditBuilder.reset();

        boolean original = Config.enable_audit_sql;
        try {
            Config.enable_audit_sql = false;

            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(3);
            serializer.writeEofString("select * from no_such_table_post1799");
            ConnectContext ctx =
                    initMockContext(mockChannel(serializer.toByteBuffer()), GlobalStateMgr.getCurrentState());
            ctx.setCurrentUserIdentity(UserIdentity.ROOT);
            ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
            myContext.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
            myContext.setDatabase("testDb1");

            ConnectProcessor processor = new ConnectProcessor(ctx);
            processor.processOnce();

            AuditEvent auditEvent = ctx.getAuditEventBuilder().build();
            Assertions.assertEquals(QueryState.MysqlStateType.ERR.name(), auditEvent.state);
            Assertions.assertEquals("?", auditEvent.stmt);
            Assertions.assertEquals("", auditEvent.errorMessage);
        } finally {
            Config.enable_audit_sql = original;
        }
    }

    // ignore_empty only helps if a successful statement really leaves the field empty.
    @Test
    public void testAuditLeavesErrorMessageEmptyOnSuccess() throws Exception {
        auditBuilder.reset();

        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(3);
        serializer.writeEofString("select 1");
        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        myContext.setCurrentCatalog(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME);
        myContext.setDatabase("testDb1");

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();

        AuditEvent auditEvent = ctx.getAuditEventBuilder().build();
        Assertions.assertNotEquals(QueryState.MysqlStateType.ERR.name(), auditEvent.state);
        Assertions.assertEquals("", auditEvent.errorMessage);
    }

    // A forwarding follower never analyzes the statement, so its local parse tree still carries
    // CTE aliases and unqualified names. When the Leader resolved the relations and shipped them
    // back, the follower must log the Leader's list rather than its own inaccurate collection.
    @Test
    public void testQueriedRelationsPrefersLeaderResultWhenForwarded() throws Exception {
        ConnectProcessor processor = new ConnectProcessor(new ConnectContext());

        List<String> leaderRelations = Arrays.asList("default_catalog.k.leader_only_table");
        TMasterOpResult leaderResult = new TMasterOpResult();
        leaderResult.setQueried_relations(leaderRelations);

        LeaderOpExecutor leaderOpExecutor = Mockito.mock(LeaderOpExecutor.class);
        Mockito.when(leaderOpExecutor.getResult()).thenReturn(leaderResult);

        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getIsForwardToLeaderOrInit(false)).thenReturn(true);
        Mockito.when(executor.getLeaderOpExecutor()).thenReturn(leaderOpExecutor);

        // Local collection would yield default_catalog.testDb1.testTable1, but the Leader's list must win.
        StatementBase localStmt = UtFrameUtils.parseStmtWithNewParser("select v1 from testTable1", ctx);

        Assertions.assertEquals(leaderRelations, processor.queriedRelationsForAudit(executor, localStmt));
    }

    // An explicitly-provided empty list from the Leader ("resolved no relations", e.g. a CTE-only
    // query) must be preferred, not mistaken for "field missing" and overridden by local collection.
    // Regressing the null-check to an isEmpty-check would silently re-log the CTE alias, so guard it.
    @Test
    public void testQueriedRelationsPrefersEmptyLeaderResultWhenForwarded() throws Exception {
        ConnectProcessor processor = new ConnectProcessor(new ConnectContext());

        List<String> leaderRelations = new ArrayList<>();
        TMasterOpResult leaderResult = new TMasterOpResult();
        leaderResult.setQueried_relations(leaderRelations);
        // The empty list is still marked present on the wire.
        Assertions.assertTrue(leaderResult.isSetQueried_relations());

        LeaderOpExecutor leaderOpExecutor = Mockito.mock(LeaderOpExecutor.class);
        Mockito.when(leaderOpExecutor.getResult()).thenReturn(leaderResult);

        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getIsForwardToLeaderOrInit(false)).thenReturn(true);
        Mockito.when(executor.getLeaderOpExecutor()).thenReturn(leaderOpExecutor);

        // Local collection is non-empty here, so an empty result can only mean the Leader's empty
        // list was preferred over a local fallback.
        StatementBase localStmt = UtFrameUtils.parseStmtWithNewParser("select v1 from testTable1", ctx);
        Assertions.assertFalse(
                AnalyzerUtils.collectAllTableAndViewRelationNamesForAudit(localStmt).isEmpty());

        Assertions.assertEquals(leaderRelations, processor.queriedRelationsForAudit(executor, localStmt));
    }

    // Statements that run locally (not forwarded) have an analyzed parse tree, so the follower
    // falls back to its own accurate collection.
    @Test
    public void testQueriedRelationsFallsBackToLocalWhenNotForwarded() throws Exception {
        ConnectProcessor processor = new ConnectProcessor(new ConnectContext());

        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getIsForwardToLeaderOrInit(false)).thenReturn(false);

        StatementBase localStmt = UtFrameUtils.parseStmtWithNewParser("select v1 from testTable1", ctx);

        Assertions.assertEquals(Arrays.asList(qualifiedRelationName("testDb1", "testTable1")),
                processor.queriedRelationsForAudit(executor, localStmt));
    }

    // A forwarded statement that resolves to no real relations (e.g. a CTE-only query) must still
    // mark queried_relations as set. Otherwise the follower cannot tell "leader found none" from
    // "leader too old to send the field" and falls back to its unanalyzed parse tree, which still
    // holds the CTE alias -- re-introducing exactly the inaccuracy this fix removes.
    @Test
    public void testProxyExecuteSetsEmptyQueriedRelationsForCteOnlyStatement() throws Exception {
        StatementBase analyzedCteOnly =
                UtFrameUtils.parseStmtWithNewParser("with t as (select 1) select * from t", ctx);
        Assertions.assertTrue(
                AnalyzerUtils.collectAllTableAndViewRelationNamesForAudit(analyzedCteOnly).isEmpty());

        TMasterOpRequest request = new TMasterOpRequest();
        request.setCatalog("default");
        request.setDb("testDb1");
        request.setUser("root");
        request.setSql("with t as (select 1) select * from t");
        request.setIsInternalStmt(true);
        request.setCurrent_user_ident(new TUserIdentity().setUsername("root").setHost("127.0.0.1"));
        request.setQueryId(UUIDUtil.genTUniqueId());
        request.setSession_id(UUID.randomUUID().toString());
        request.setIsLastStmt(true);

        ConnectContext context = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        context.setCurrentCatalog("default");
        context.setDatabase("testDb1");
        context.setQualifiedUser("root");
        context.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.setCurrentRoleIds(UserIdentity.ROOT);
        context.setSessionId(UUID.randomUUID());
        context.setThreadLocalInfo();

        ConnectProcessor processor = new ConnectProcessor(context);
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (mock, mockCtx) -> {
                    Mockito.doNothing().when(mock).execute();
                    Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(null);
                    Mockito.when(mock.getParsedStmt()).thenReturn(analyzedCteOnly);
                })) {
            TMasterOpResult result = processor.proxyExecute(request, null);
            Assertions.assertTrue(result.isSetQueried_relations());
            Assertions.assertTrue(result.getQueried_relations().isEmpty());
        }
    }

    // queried_relations must be populated even when execute() throws after analysis. Otherwise the
    // follower sees "field missing" on an error, falls back to its unanalyzed parse tree, and a
    // failed forwarded statement gets an inaccurate audit log. The collection runs in a finally
    // around execute(), so an already-analyzed statement still ships its resolved relations.
    @Test
    public void testProxyExecuteSetsQueriedRelationsWhenExecuteFails() throws Exception {
        StatementBase analyzed = UtFrameUtils.parseStmtWithNewParser("select v1 from testTable1", ctx);

        TMasterOpRequest request = new TMasterOpRequest();
        request.setCatalog("default");
        request.setDb("testDb1");
        request.setUser("root");
        request.setSql("select v1 from testTable1");
        request.setIsInternalStmt(true);
        request.setCurrent_user_ident(new TUserIdentity().setUsername("root").setHost("127.0.0.1"));
        request.setQueryId(UUIDUtil.genTUniqueId());
        request.setSession_id(UUID.randomUUID().toString());
        request.setIsLastStmt(true);

        ConnectContext context = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        context.setCurrentCatalog("default");
        context.setDatabase("testDb1");
        context.setQualifiedUser("root");
        context.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        context.setCurrentUserIdentity(UserIdentity.ROOT);
        context.setCurrentRoleIds(UserIdentity.ROOT);
        context.setSessionId(UUID.randomUUID());
        context.setThreadLocalInfo();

        ConnectProcessor processor = new ConnectProcessor(context);
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (mock, mockCtx) -> {
                    Mockito.doThrow(new RuntimeException("execution failed")).when(mock).execute();
                    Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(null);
                    Mockito.when(mock.getParsedStmt()).thenReturn(analyzed);
                })) {
            TMasterOpResult result = processor.proxyExecute(request, null);
            Assertions.assertTrue(result.isSetQueried_relations());
            Assertions.assertEquals(Arrays.asList(qualifiedRelationName("testDb1", "testTable1")),
                    result.getQueried_relations());
        }
    }

    // queried_relations is populated in the shared proxyExecute(), so every forward path is covered,
    // including Arrow Flight SQL: ArrowFlightSqlConnectProcessor overrides doProxyExecute() but must
    // inherit proxyExecute(). If it ever overrides proxyExecute(), forwarded Arrow queries would
    // bypass the population and regress to logging CTE aliases / unqualified names -- guard that here.
    @Test
    public void testArrowFlightSqlInheritsProxyExecute() throws Exception {
        Method proxyExecute = ArrowFlightSqlConnectProcessor.class.getMethod(
                "proxyExecute", TMasterOpRequest.class, Frontend.class);
        Assertions.assertEquals(ConnectProcessor.class, proxyExecute.getDeclaringClass(),
                "ArrowFlightSqlConnectProcessor must inherit proxyExecute() so forwarded queries "
                        + "populate queried_relations");
    }

    @Test
    public void testQueryWithInlineWarehouse() throws Exception {
        Config.run_mode = RunMode.SHARED_DATA.getName();
        RunMode.detectRunMode();
        Config.enable_collect_query_detail_info = true;

        WarehouseComputeResourceProvider originalProvider =
                Deencapsulation.getField(GlobalStateMgr.getCurrentState().getWarehouseMgr(), "computeResourceProvider");
        WarehouseComputeResourceProvider spyProvider = Mockito.spy(originalProvider);
        Mockito.doReturn(true).when(spyProvider).isResourceAvailable(Mockito.any());
        Deencapsulation.setField(GlobalStateMgr.getCurrentState().getWarehouseMgr(), "computeResourceProvider", spyProvider);

        try {
            GlobalStateMgr.getCurrentState().getWarehouseMgr().addWarehouse(new DefaultWarehouse(2, "wh2"));
            GlobalStateMgr.getCurrentState().getWarehouseMgr().addWarehouse(new DefaultWarehouse(3, "wh3"));

            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(3);
            serializer.writeEofString("select /*+SET_VAR(enable_constant_execute_in_fe=false,warehouse='wh2')*/ 1");
            ByteBuffer packet = serializer.toByteBuffer();

            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            ctx.setCurrentUserIdentity(UserIdentity.ROOT);
            ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
            ctx.setQualifiedUser(UserIdentity.ROOT.getUser());
            ctx.setQueryId(UUIDUtil.genUUID());

            ConnectProcessor processor = new ConnectProcessor(ctx);

            processor.processOnce();
            Assertions.assertEquals(MysqlCommand.COM_QUERY, myContext.getCommand());

            QueryDetail queryDetail = ctx.getQueryDetail();
            Assertions.assertEquals("wh2", queryDetail.getWarehouse());

            DefaultCoordinator coordinator = (DefaultCoordinator) ctx.getExecutor().getCoordinator();
            Assertions.assertEquals(2, coordinator.getJobSpec().getComputeResource().getWarehouseId());

            AuditEvent auditEvent = ctx.getAuditEventBuilder().build();
            Assertions.assertEquals("wh2", auditEvent.warehouse);
        } finally {
            Deencapsulation.setField(GlobalStateMgr.getCurrentState().getWarehouseMgr(),
                    "computeResourceProvider", originalProvider);
            Config.enable_collect_query_detail_info = false;
            Config.run_mode = RunMode.SHARED_NOTHING.getName();
            RunMode.detectRunMode();
        }
    }

    private String qualifiedRelationName(String dbName, String tableName) {
        return String.format("%s.%s.%s", InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, dbName, tableName);
    }

    @Test
    public void testQueryWithSetWarehouse() throws Exception {
        Config.run_mode = RunMode.SHARED_DATA.getName();
        RunMode.detectRunMode();
        Config.enable_collect_query_detail_info = true;

        WarehouseComputeResourceProvider originalProvider =
                Deencapsulation.getField(GlobalStateMgr.getCurrentState().getWarehouseMgr(), "computeResourceProvider");
        WarehouseComputeResourceProvider spyProvider = Mockito.spy(originalProvider);
        Mockito.doReturn(true).when(spyProvider).isResourceAvailable(Mockito.any());
        Deencapsulation.setField(GlobalStateMgr.getCurrentState().getWarehouseMgr(), "computeResourceProvider", spyProvider);

        try {
            GlobalStateMgr.getCurrentState().getWarehouseMgr().addWarehouse(new DefaultWarehouse(2, "wh2"));
            GlobalStateMgr.getCurrentState().getWarehouseMgr().addWarehouse(new DefaultWarehouse(3, "wh3"));

            MysqlSerializer serializer = MysqlSerializer.newInstance();
            serializer.writeInt1(3);
            serializer.writeEofString("select /*+SET_VAR(enable_constant_execute_in_fe=false)*/ 1");
            ByteBuffer packet = serializer.toByteBuffer();

            ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());
            ctx.getSessionVariable().setWarehouseName("wh3");

            ConnectProcessor processor = new ConnectProcessor(ctx);

            processor.processOnce();
            Assertions.assertEquals(MysqlCommand.COM_QUERY, myContext.getCommand());

            QueryDetail queryDetail = ctx.getQueryDetail();
            Assertions.assertEquals("wh3", queryDetail.getWarehouse());

            DefaultCoordinator coordinator = (DefaultCoordinator) ctx.getExecutor().getCoordinator();
            Assertions.assertEquals(3, coordinator.getJobSpec().getComputeResource().getWarehouseId());

            AuditEvent auditEvent = ctx.getAuditEventBuilder().build();
            Assertions.assertEquals("wh3", auditEvent.warehouse);
        } finally {
            Deencapsulation.setField(GlobalStateMgr.getCurrentState().getWarehouseMgr(),
                    "computeResourceProvider", originalProvider);
            Config.enable_collect_query_detail_info = false;
            Config.run_mode = RunMode.SHARED_NOTHING.getName();
            RunMode.detectRunMode();
        }
    }

    @Test
    public void testQueryFail() throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(queryPacket), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);

        // Mock statement executor
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (mock, mockCtx) -> {
                    Mockito.doThrow(new IOException("Fail")).when(mock).execute();
                    Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(statistics);
                })) {
            processor.processOnce();
            Assertions.assertEquals(MysqlCommand.COM_QUERY, myContext.getCommand());
        }
    }

    @Test
    public void testQueryFail2() throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(queryPacket), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);

        // Mock statement executor
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (mock, mockCtx) -> {
                    Mockito.doThrow(new NullPointerException("Fail")).when(mock).execute();
                    Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(statistics);
                })) {
            processor.processOnce();
            Assertions.assertEquals(MysqlCommand.COM_QUERY, myContext.getCommand());
            Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlErrPacket);
        }
    }

    @Test
    public void testQueryWithCustomQueryId() throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(queryPacket), GlobalStateMgr.getCurrentState());
        ctx.getSessionVariable().setCustomQueryId("a_custom_query_id");

        ConnectProcessor processor = new ConnectProcessor(ctx);

        AtomicReference<String> customQueryId = new AtomicReference<>();
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (mock, mockCtx) -> {
                    Mockito.doAnswer(invocation -> {
                        customQueryId.set(ctx.getCustomQueryId());
                        return null;
                    }).when(mock).execute();
                    Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(null);
                })) {
            processor.processOnce();
            Assertions.assertEquals(MysqlCommand.COM_QUERY, myContext.getCommand());
            // verify customQueryId is set during query execution
            Assertions.assertEquals("a_custom_query_id", customQueryId.get());
            // customQueryId is cleared after query finished
            Assertions.assertEquals("", ctx.getCustomQueryId());
            Assertions.assertEquals("", ctx.getSessionVariable().getCustomQueryId());
        }
    }

    @ParameterizedTest
    @MethodSource("customQueryIdCases")
    public void testAuditRecordsEffectiveCustomQueryId(String sql, String expectedCustomQueryId) throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(createQueryPacket(sql)), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        ctx.getSessionVariable().setCustomQueryId("session_id");

        new ConnectProcessor(ctx).processOnce();

        Assertions.assertEquals(expectedCustomQueryId, ctx.getAuditEventBuilder().build().customQueryId);
    }

    private static Stream<Arguments> customQueryIdCases() {
        return Stream.of(
                Arguments.of("select /*+SET_VAR(custom_query_id='hinted_id')*/ 1", "hinted_id"),
                Arguments.of("prepare s1 from 'select /*+SET_VAR(custom_query_id=\"hinted_id\")*/ 1'; execute s1", "hinted_id"),
                Arguments.of("select 1", "session_id"));
    }

    private static final String AUDIT_TEST_ACCESS_KEY = "AKIA_AUDIT_TEST_AK";
    private static final String AUDIT_TEST_SECRET_KEY = "AUDIT_TEST_SECRET_SK";
    private static final String AUDIT_TEST_FILES = "FILES('path'='s3://bucket/dir/*.parquet', 'format'='parquet', " +
            "'aws.s3.region'='us-west-2', 'aws.s3.access_key'='" + AUDIT_TEST_ACCESS_KEY + "', " +
            "'aws.s3.secret_key'='" + AUDIT_TEST_SECRET_KEY + "')";

    @ParameterizedTest
    @MethodSource("auditCredentialCases")
    public void testAuditRedactsCredentialsTheCheckerMisses(String sql) throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(createQueryPacket(sql)), GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
        // Every case must reach the last branch of formatStmt: a statement that parses but that
        // AuditEncryptionChecker does not flag. Only that branch depends on the defense-in-depth
        // redaction. Some branches audit a multi-statement request once, with the whole text and
        // the last statement, so the last statement is the one that must not be flagged.
        List<StatementBase> stmts = SqlParser.parse(sql, ctx.getSessionVariable());
        Assertions.assertFalse(AuditEncryptionChecker.needEncrypt(stmts.get(stmts.size() - 1)), sql);

        new MockUp<StmtExecutor>() {
            // Only the audit statement matters; running FILES() would reach out to object storage.
            @Mock
            public void execute() {
            }

            @Mock
            public PQueryStatistics getQueryStatisticsForAuditLog() {
                return null;
            }
        };
        // Check every audit event the request emits, whether it is audited once or per statement.
        List<String> auditStmts = new ArrayList<>();
        new MockUp<AuditEventProcessor>() {
            @Mock
            public void handleAuditEvent(AuditEvent event) {
                auditStmts.add(event.stmt);
            }
        };
        new ConnectProcessor(ctx).processOnce();

        Assertions.assertFalse(auditStmts.isEmpty(), sql);
        for (String auditStmt : auditStmts) {
            Assertions.assertFalse(auditStmt.contains(AUDIT_TEST_ACCESS_KEY), auditStmt);
            Assertions.assertFalse(auditStmt.contains(AUDIT_TEST_SECRET_KEY), auditStmt);
        }
        Assertions.assertTrue(auditStmts.stream().anyMatch(s -> s.contains("***")), auditStmts.toString());
    }

    private static Stream<Arguments> auditCredentialCases() {
        return Stream.of(
                Arguments.of("SELECT * FROM t0 JOIN " + AUDIT_TEST_FILES + " f ON t0.k1 = f.k1"),
                Arguments.of("WITH f AS (SELECT * FROM " + AUDIT_TEST_FILES + ") SELECT * FROM f"),
                Arguments.of("SELECT * FROM t0 WHERE k1 IN (SELECT k1 FROM " + AUDIT_TEST_FILES + ")"),
                Arguments.of("CREATE TABLE t1 AS SELECT * FROM " + AUDIT_TEST_FILES),
                // A flagged statement followed by one that is not flagged, in one request.
                Arguments.of("SELECT * FROM " + AUDIT_TEST_FILES + "; SELECT 1"),
                Arguments.of("PREPARE s1 FROM 'SELECT * FROM " + AUDIT_TEST_FILES.replace('\'', '"') + "'"),
                // The credentials are redacted before the line separators are folded.
                Arguments.of("SELECT *\nFROM t0\nJOIN " + AUDIT_TEST_FILES.replace(", ", ",\n") +
                        " f\nON t0.k1 = f.k1"),
                Arguments.of("SELECT * FROM t0 JOIN " + AUDIT_TEST_FILES.replace("'='", "'=/* c */\n'") +
                        " f ON t0.k1 = f.k1"),
                // Folding the line separators takes the quote in "it's" for the end of the first literal and joins
                // the next line to the comment.
                Arguments.of("SELECT 'C:\\\\temp\\\\' AS dir -- it's a path\n" +
                        ", http_request(url => 'http://x/', password => '" + AUDIT_TEST_SECRET_KEY + "')"),
                Arguments.of("SELECT http_request(url => 'http://x/', body => '\"password\"=abc', password => '" +
                        AUDIT_TEST_SECRET_KEY + "')"),
                // Credential keys that AuditEncryptionChecker does not look for, in a plain FROM.
                Arguments.of("SELECT * FROM FILES('path'='gs://bucket/dir/*.parquet', 'format'='parquet', " +
                        "'gcp.gcs.service_account_email'='sa@example.iam.gserviceaccount.com', " +
                        "'gcp.gcs.service_account_private_key_id'='" + AUDIT_TEST_ACCESS_KEY + "', " +
                        "'gcp.gcs.service_account_private_key'='" + AUDIT_TEST_SECRET_KEY + "')"));
    }

    @Test
    public void testQueryWithCustomSessionName() throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(queryPacket), GlobalStateMgr.getCurrentState());
        ctx.getSessionVariable().setCustomSessionName("session_name");

        ConnectProcessor processor = new ConnectProcessor(ctx);

        AtomicReference<String> customSessionName = new AtomicReference<>();
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (mock, mockCtx) -> {
                    Mockito.doAnswer(invocation -> {
                        customSessionName.set(ctx.getCustomSessionName());
                        return null;
                    }).when(mock).execute();
                    Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(null);
                })) {
            processor.processOnce();
            Assertions.assertEquals(MysqlCommand.COM_QUERY, myContext.getCommand());
            // verify customSessionName is set during query execution
            Assertions.assertEquals("session_name", customSessionName.get());
            // customSessionName is NOT cleared after query finished
            Assertions.assertEquals("session_name", ctx.getCustomSessionName());
            Assertions.assertEquals("session_name", ctx.getSessionVariable().getCustomSessionName());
        }
    }

    @Test
    public void testFieldList() throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(fieldListPacket), GlobalStateMgr.getCurrentState());

        myContext.setDatabase("testDb1");
        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_FIELD_LIST, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlEofPacket);
    }

    @Test
    public void testFieldListFailEmptyTable() throws Exception {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(4);
        serializer.writeNulTerminateString("");
        serializer.writeEofString("");

        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()),
                GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_FIELD_LIST, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlErrPacket);
        Assertions.assertEquals("Empty tableName", myContext.getState().getErrorMessage());
    }

    @Test
    public void testFieldListFailNoDb() throws Exception {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(4);
        serializer.writeNulTerminateString("testTable");
        serializer.writeEofString("");

        myContext.setDatabase("testCluster:emptyDb");
        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()),
                AccessTestUtil.fetchAdminCatalog());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_FIELD_LIST, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlErrPacket);
        Assertions.assertEquals("Unknown database(testCluster:emptyDb)", myContext.getState().getErrorMessage());
    }

    @Test
    public void testFieldListFailNoTable() throws Exception {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(4);
        serializer.writeNulTerminateString("emptyTable");
        serializer.writeEofString("");

        myContext.setDatabase("testDb1");
        ConnectContext ctx = initMockContext(mockChannel(serializer.toByteBuffer()),
                GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_FIELD_LIST, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlErrPacket);
        Assertions.assertEquals("Unknown table(emptyTable)", myContext.getState().getErrorMessage());
    }

    @Test
    public void testUnsupportedCommand() throws Exception {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(5);
        ByteBuffer packet = serializer.toByteBuffer();
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_CREATE_DB, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlErrPacket);
        Assertions.assertFalse(myContext.isKilled());
    }

    @Test
    public void testUnknownCommand() throws Exception {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(101);
        ByteBuffer packet = serializer.toByteBuffer();
        ConnectContext ctx = initMockContext(mockChannel(packet), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.processOnce();
        Assertions.assertEquals(MysqlCommand.COM_SLEEP, myContext.getCommand());
        Assertions.assertTrue(myContext.getState().toResponsePacket() instanceof MysqlErrPacket);
        Assertions.assertFalse(myContext.isKilled());
    }

    @Test
    public void testNullPacket() throws Exception {
        ConnectContext ctx = initMockContext(mockChannel(null), GlobalStateMgr.getCurrentState());

        ConnectProcessor processor = new ConnectProcessor(ctx);
        processor.loopForTest();
        Assertions.assertTrue(myContext.isKilled());
    }

    @Test
    public void testAddRunningQueryDetail() throws Exception {
        com.starrocks.common.Config.enable_collect_query_detail_info = true;
        ConnectContext ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        ctx.setQueryId(UUIDUtil.genUUID());
        ConnectProcessor processor = new ConnectProcessor(ctx);
        String sql = "CREATE ROUTINE LOAD example_db.example_tbl2_ordertest1 ON example_tbl2\n" +
                "COLUMNS TERMINATED BY \",\",\n" +
                "COLUMNS (order_id, pay_dt, customer_name, nationality, temp_gender, price)\n" +
                "FROM KAFKA\n" +
                "(\n" +
                "    \"kafka_broker_list\" =\"127.0.0.1:9000\",\n" +
                "    \"kafka_topic\" = \"ordertest1\"\n" +
                ");";
        StatementBase statementBase = UtFrameUtils.parseStmtWithNewParser(sql, ctx);

        processor.executor = new StmtExecutor(ctx, statementBase);
        processor.executor.addRunningQueryDetail(statementBase);

        Assertions.assertFalse(Strings.isNullOrEmpty(QueryDetailQueue.getQueryDetailsAfterTime(0).get(0).getSql()));
    }

    @Test
    public void testProxyExecute() throws Exception {
        TMasterOpRequest request = new TMasterOpRequest();
        request.setCatalog("default");
        request.setDb("testDb1");
        request.setUser("root");
        request.setSql("select 1");
        request.setIsInternalStmt(true);
        request.setModified_variables_sql("set query_timeout = 10");
        request.setCurrent_user_ident(new TUserIdentity().setUsername("root").setHost("127.0.0.1"));
        request.setQueryId(UUIDUtil.genTUniqueId());
        request.setSession_id(UUID.randomUUID().toString());
        request.setIsLastStmt(true);

        // mock context
        ConnectContext ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
        ctx.setCurrentCatalog("default");
        ctx.setDatabase("testDb1");
        ctx.setQualifiedUser("root");
        ctx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
        ctx.setCurrentUserIdentity(UserIdentity.ROOT);
        ctx.setCurrentRoleIds(UserIdentity.ROOT);
        ctx.setSessionId(java.util.UUID.randomUUID());
        ctx.setThreadLocalInfo();

        ConnectProcessor processor = new ConnectProcessor(ctx);
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (mock, mockCtx) -> {
                    Mockito.doNothing().when(mock).execute();
                    Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(null);
                })) {
            TMasterOpResult result = processor.proxyExecute(request, null);
            Assertions.assertNotNull(result);
        }
    }

    // Verify leader-side proxy execution preserves multi-stmt context so query detail records the current stmt SQL.
    // Verify leader-side proxy execution preserves multi-stmt context so query detail records the current stmt SQL.
    @Test
    public void testProxyExecuteMultiStmtUsesStmtScopedQueryDetail() throws Exception {
        boolean enableCollectQueryDetail = Config.enable_collect_query_detail_info;
        Config.enable_collect_query_detail_info = true;
        QueryDetailQueue.TOTAL_QUERIES.clear();
        try {
            TMasterOpRequest request = new TMasterOpRequest();
            request.setCatalog("default");
            request.setDb("testDb1");
            request.setUser("root");
            request.setSql("select 1; select 2");
            request.setStmtIdx(1);
            request.setIsInternalStmt(true);
            request.setCurrent_user_ident(new TUserIdentity().setUsername("root").setHost("127.0.0.1"));
            request.setQueryId(UUIDUtil.genTUniqueId());
            request.setSession_id(UUID.randomUUID().toString());
            request.setIsLastStmt(true);

            ConnectContext ctx = UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT);
            ctx.setCurrentCatalog("default");
            ctx.setDatabase("testDb1");
            ctx.setQualifiedUser("root");
            ctx.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
            ctx.setCurrentUserIdentity(UserIdentity.ROOT);
            ctx.setCurrentRoleIds(UserIdentity.ROOT);
            ctx.setSessionId(UUID.randomUUID());
            ctx.setThreadLocalInfo();

            ConnectProcessor processor = new ConnectProcessor(ctx);
            new MockUp<StmtExecutor>() {
                @Mock
                public void execute() {
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            TMasterOpResult result = processor.proxyExecute(request, null);
            Assertions.assertNotNull(result);
            Assertions.assertTrue(ctx.isMultiStmt());

            List<QueryDetail> details = QueryDetailQueue.getQueryDetailsAfterTime(0);
            Assertions.assertFalse(details.isEmpty());
            Assertions.assertFalse(details.get(0).getSql().contains(";"));
        } finally {
            Config.enable_collect_query_detail_info = enableCollectQueryDetail;
            QueryDetailQueue.TOTAL_QUERIES.clear();
        }
    }

    @Test
    public void testProxyExecuteUserIdentityIsNull() throws Exception {
        TMasterOpRequest request = new TMasterOpRequest();
        request.setCatalog("default");
        request.setDb("testDb1");
        request.setUser("root");
        request.setSql("select 1");
        request.setIsInternalStmt(true);
        request.setModified_variables_sql("set query_timeout = 10");
        request.setQueryId(UUIDUtil.genTUniqueId());
        request.setSession_id(UUID.randomUUID().toString());
        request.setIsLastStmt(true);

        ConnectContext context = new ConnectContext();
        ConnectProcessor processor = new ConnectProcessor(context);
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (mock, mockCtx) -> {
                    Mockito.doNothing().when(mock).execute();
                    Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(null);
                })) {
            TMasterOpResult result = processor.proxyExecute(request, null);
            Assertions.assertNotNull(result);
            Assertions.assertTrue(context.getState().isError());
        }
    }

    /**
     * Verify COM_STMT_EXECUTE query path still registers and initializes tracing correctly.
     */
    @Test
    public void testHandleExecuteTracingForQuery() throws Exception {
        // Create a prepared statement packet for COM_STMT_EXECUTE
        ByteBuffer executePacket = createExecutePacket(1, new ArrayList<>());
        ConnectContext ctx = initMockContext(mockChannel(executePacket), GlobalStateMgr.getCurrentState());

        // Create a prepared statement context with a query statement
        PrepareStmt prepareStmt = createMockPrepareStmt("SELECT 1 + 2");
        PrepareStmtContext prepareCtx = new PrepareStmtContext(prepareStmt, ctx, null);
        ctx.putPreparedStmt("1", prepareCtx);

        ConnectProcessor processor = new ConnectProcessor(ctx);

        // Track method calls
        AtomicReference<Boolean> tracersRegistered = new AtomicReference<>(false);
        AtomicReference<Boolean> tracersInitialized = new AtomicReference<>(false);

        // Mock Tracers
        try (MockedStatic<Tracers> tracersMock = Mockito.mockStatic(Tracers.class, Mockito.CALLS_REAL_METHODS)) {
            tracersMock.when(() -> Tracers.register(Mockito.any(ConnectContext.class)))
                    .thenAnswer(invocation -> {
                        tracersRegistered.set(true);
                        return null;
                    });
            tracersMock.when(() -> Tracers.init(Mockito.any(ConnectContext.class), Mockito.any(), Mockito.any()))
                    .thenAnswer(invocation -> {
                        tracersInitialized.set(true);
                        return null;
                    });

            // Mock StmtExecutor
            try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                    (mock, mockCtx) -> {
                        Mockito.doNothing().when(mock).execute();
                        Mockito.when(mock.getQueryStatisticsForAuditLog()).thenReturn(statistics);
                        Mockito.when(mock.getParsedStmt()).thenReturn(prepareStmt);
                        // mockConstruction skips real constructor; replicate originStmt setup
                        if (mockCtx.arguments().size() >= 2
                                && mockCtx.arguments().get(1) instanceof StatementBase) {
                            StatementBase stmt = (StatementBase) mockCtx.arguments().get(1);
                            Deencapsulation.setField(mock, "originStmt", stmt.getOrigStmt());
                        }
                        Mockito.when(mock.getOriginStmtInString()).thenCallRealMethod();
                    })) {
                processor.processOnce();

                // Verify that tracers are properly initialized for query statements
                Assertions.assertTrue(tracersRegistered.get(), "Tracers should be registered for query statements");
                Assertions.assertTrue(tracersInitialized.get(), "Tracers should be initialized for query statements");
                Assertions.assertEquals(MysqlCommand.COM_STMT_EXECUTE, myContext.getCommand());
                Assertions.assertEquals("SELECT 1 + 2 AS `1 + 2`", processor.executor.getOriginStmtInString());
            }
        }
    }

    // Verify COM_STMT_EXECUTE emits both BEFORE and AFTER audit records on success.
    @Test
    public void testHandleExecuteAuditBeforeAndAfter() throws Exception {
        boolean oldAuditStmtBeforeExecute = Config.audit_stmt_before_execute;
        Config.audit_stmt_before_execute = true;
        try {
            ByteBuffer executePacket = createExecutePacket(1, new ArrayList<>());
            ConnectContext ctx = initMockContext(mockChannel(executePacket), GlobalStateMgr.getCurrentState());

            PrepareStmt prepareStmt = createMockPrepareStmt("SELECT 1 + 2");
            PrepareStmtContext prepareCtx = new PrepareStmtContext(prepareStmt, ctx, null);
            ctx.putPreparedStmt("1", prepareCtx);

            List<String> auditRecords = new ArrayList<>();
            ConnectProcessor processor = new ConnectProcessor(ctx) {
                @Override
                public void auditBeforeExec(String origStmt, StatementBase parsedStmt) {
                    auditRecords.add("BEFORE:" + origStmt);
                }

                @Override
                public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                           String digestFromLeader) {
                    auditRecords.add("AFTER:" + ctx.getState().toString() + ":" + origStmt);
                }
            };

            new MockUp<StmtExecutor>() {
                @Mock
                public void execute() throws Exception {
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();
            Assertions.assertEquals(2, auditRecords.size());
            Assertions.assertTrue(auditRecords.get(0).startsWith("BEFORE:SELECT 1 + 2"));
            Assertions.assertTrue(auditRecords.get(1).startsWith("AFTER:OK:SELECT 1 + 2"));
        } finally {
            Config.audit_stmt_before_execute = oldAuditStmtBeforeExecute;
        }
    }

    // Verify COM_STMT_EXECUTE still emits AFTER audit when execution fails after BEFORE audit.
    @Test
    public void testHandleExecuteAuditBeforeAndAfterOnFailure() throws Exception {
        boolean oldAuditStmtBeforeExecute = Config.audit_stmt_before_execute;
        Config.audit_stmt_before_execute = true;
        try {
            ByteBuffer executePacket = createExecutePacket(1, new ArrayList<>());
            ConnectContext ctx = initMockContext(mockChannel(executePacket), GlobalStateMgr.getCurrentState());

            PrepareStmt prepareStmt = createMockPrepareStmt("SELECT 1 + 2");
            PrepareStmtContext prepareCtx = new PrepareStmtContext(prepareStmt, ctx, null);
            ctx.putPreparedStmt("1", prepareCtx);

            List<String> auditRecords = new ArrayList<>();
            ConnectProcessor processor = new ConnectProcessor(ctx) {
                @Override
                public void auditBeforeExec(String origStmt, StatementBase parsedStmt) {
                    auditRecords.add("BEFORE:" + origStmt);
                }

                @Override
                public void auditAfterExec(String origStmt, StatementBase parsedStmt, PQueryStatistics statistics,
                                           String digestFromLeader) {
                    auditRecords.add("AFTER:" + ctx.getState().toString() + ":" + origStmt);
                }
            };

            new MockUp<StmtExecutor>() {
                @Mock
                public void execute() throws Exception {
                    throw new IOException("mock execute failure");
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();
            Assertions.assertEquals(2, auditRecords.size());
            Assertions.assertTrue(auditRecords.get(0).startsWith("BEFORE:SELECT 1 + 2"));
            Assertions.assertTrue(auditRecords.get(1).startsWith("AFTER:ERR:SELECT 1 + 2"));
        } finally {
            Config.audit_stmt_before_execute = oldAuditStmtBeforeExecute;
        }
    }

    // Verify COM_STMT_EXECUTE before-audit starts from a reset builder instead of reusing stale base fields.
    @Test
    public void testHandleExecuteAuditBeforeUsesFreshBuilderBaseFields() throws Exception {
        boolean oldAuditStmtBeforeExecute = Config.audit_stmt_before_execute;
        Config.audit_stmt_before_execute = true;
        try {
            ByteBuffer executePacket = createExecutePacket(1, new ArrayList<>());
            ConnectContext ctx = initMockContext(mockChannel(executePacket), GlobalStateMgr.getCurrentState());
            myContext.setDatabase("testDb1");

            PrepareStmt prepareStmt = createMockPrepareStmt("SELECT 1 + 2");
            PrepareStmtContext prepareCtx = new PrepareStmtContext(prepareStmt, ctx, null);
            ctx.putPreparedStmt("1", prepareCtx);

            ctx.getAuditEventBuilder().reset();
            ctx.getAuditEventBuilder().setUser("stale-user").setDb("stale-db");

            AtomicReference<String> beforeAuditUser = new AtomicReference<>();
            AtomicReference<String> beforeAuditDb = new AtomicReference<>();
            ConnectProcessor processor = new ConnectProcessor(ctx) {
                @Override
                public void auditBeforeExec(String origStmt, StatementBase parsedStmt) {
                    AuditEvent snapshot = ctx.getAuditEventBuilder().buildSnapshot();
                    beforeAuditUser.set(snapshot.user);
                    beforeAuditDb.set(snapshot.db);
                    super.auditBeforeExec(origStmt, parsedStmt);
                }
            };

            new MockUp<StmtExecutor>() {
                @Mock
                public void execute() {
                }

                @Mock
                public PQueryStatistics getQueryStatisticsForAuditLog() {
                    return null;
                }
            };

            processor.processOnce();
            Assertions.assertEquals("testCluster:user", beforeAuditUser.get());
            Assertions.assertEquals("testDb1", beforeAuditDb.get());
        } finally {
            Config.audit_stmt_before_execute = oldAuditStmtBeforeExecute;
        }
    }

    /**
     * Helper method to create a COM_STMT_EXECUTE packet
     */
    private ByteBuffer createExecutePacket(int stmtId, List<Object> params) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();

        // Command type COM_STMT_EXECUTE (0x17 = 23)
        serializer.writeInt1(23);

        // Statement ID
        serializer.writeInt4(stmtId);

        // Flags (0 = CURSOR_TYPE_NO_CURSOR)
        serializer.writeInt1(0);

        // Iteration count (always 1)
        serializer.writeInt4(1);

        // NULL bitmap (empty for no parameters)
        int nullBitmapLength = (params.size() + 7) / 8;
        if (nullBitmapLength > 0) {
            byte[] nullBitmap = new byte[nullBitmapLength];
            serializer.writeBytes(nullBitmap);
        }

        // new_params_bind_flag (0 = types not included)
        if (params.size() > 0) {
            serializer.writeInt1(0);
        }

        return serializer.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
    }

    private ByteBuffer createQueryPacket(String sql) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(3);
        serializer.writeEofString(sql);
        return serializer.toByteBuffer();
    }

    private ByteBuffer createPreparePacket(String sql) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        serializer.writeInt1(MysqlCommand.COM_STMT_PREPARE.getCommandCode());
        serializer.writeEofString(sql);
        return serializer.toByteBuffer();
    }

    /**
     * Helper method to create a mock PrepareStmt
     */
    private PrepareStmt createMockPrepareStmt(String sql) {
        try {
            // Create a simple statement for testing
            StatementBase innerStmt = UtFrameUtils.parseStmtWithNewParser(sql,
                    UtFrameUtils.initCtxForNewPrivilege(UserIdentity.ROOT));
            return new PrepareStmt("test_stmt", innerStmt, null);
        } catch (Exception e) {
            // Return a simple mock for test purposes
            return new PrepareStmt("test_stmt", null, null);
        }
    }

    // Runs one query with enable_sql_desensitize_in_log on and returns what the given classes logged,
    // including the messages of any logged throwable and its causes.
    private List<String> logsOfDesensitizedQuery(String sql, Class<?>... loggingClasses) throws Exception {
        List<String> lines = new ArrayList<>();
        AbstractAppender appender = new AbstractAppender("desensitize-capture-" + UUID.randomUUID(), null, null) {
            @Override
            public void append(LogEvent event) {
                StringBuilder text = new StringBuilder(event.getMessage().getFormattedMessage());
                for (Throwable t = event.getThrown(); t != null; t = t.getCause()) {
                    text.append(' ').append(t.getMessage());
                }
                lines.add(text.toString());
            }
        };
        appender.start();
        List<Logger> loggers = new ArrayList<>();
        List<Level> prevLevels = new ArrayList<>();
        for (Class<?> c : loggingClasses) {
            Logger logger = (Logger) LogManager.getLogger(c);
            loggers.add(logger);
            prevLevels.add(logger.getLevel());
            logger.addAppender(appender);
            logger.setLevel(Level.TRACE);
        }
        boolean prevDesensitize = Config.enable_sql_desensitize_in_log;
        Config.enable_sql_desensitize_in_log = true;
        try {
            ConnectContext ctx = initMockContext(mockChannel(createQueryPacket(sql)), GlobalStateMgr.getCurrentState());
            new ConnectProcessor(ctx).processOnce();
            Assertions.assertTrue(ctx.getState().isError());
        } finally {
            Config.enable_sql_desensitize_in_log = prevDesensitize;
            for (int i = 0; i < loggers.size(); i++) {
                loggers.get(i).removeAppender(appender);
                loggers.get(i).setLevel(prevLevels.get(i));
            }
        }
        return lines;
    }

    // A parse failure has no statement to digest: neither the SQL nor the parser message (which quotes the
    // offending token) may be logged.
    @Test
    public void testParseFailureLogIsDesensitized() throws Exception {
        List<String> lines = logsOfDesensitizedQuery("select * from t where ssn 'SECRET_PARSE'", ConnectProcessor.class);
        Assertions.assertFalse(lines.isEmpty());
        for (String line : lines) {
            Assertions.assertFalse(line.contains("SECRET_PARSE"), line);
        }
    }

    // A failure after parsing logs the statement with literals digested, but not the error message,
    // which here embeds the whole expression.
    @Test
    public void testStatementFailureLogsDigestedSql() throws Exception {
        List<String> lines = logsOfDesensitizedQuery("select 'a' regexp 'SECRET_EXEC('",
                ConnectProcessor.class, StmtExecutor.class);
        // the failure type stays, the message does not
        Assertions.assertTrue(lines.stream().anyMatch(l -> l.matches(
                        "(?s)execute Exception, error: [\\w.$]+(\\(\\w+\\))?: <desensitized>, sql: SELECT \\? REGEXP \\?.*")),
                lines.toString());
        for (String line : lines) {
            Assertions.assertFalse(line.contains("SECRET_EXEC"), line);
        }
    }
}
