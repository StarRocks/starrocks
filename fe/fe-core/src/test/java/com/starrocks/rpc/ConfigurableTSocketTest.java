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

package com.starrocks.rpc;

import com.starrocks.common.Config;
import com.starrocks.common.ThriftServer;
import com.starrocks.thrift.BackendService;
import com.starrocks.thrift.FrontendService;
import com.starrocks.thrift.TBackend;
import com.starrocks.thrift.TBinaryLiteral;
import com.starrocks.thrift.TGetTabletsInfoRequest;
import com.starrocks.thrift.TGetTabletsInfoResult;
import com.starrocks.thrift.TMasterResult;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TReportRequest;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TTablet;
import com.starrocks.thrift.TTabletInfo;
import com.starrocks.thrift.TTabletStat;
import com.starrocks.thrift.TTabletStatResult;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.thrift.TProcessor;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TField;
import org.apache.thrift.protocol.TMessage;
import org.apache.thrift.protocol.TMessageType;
import org.apache.thrift.protocol.TProtocolException;
import org.apache.thrift.protocol.TStruct;
import org.apache.thrift.protocol.TType;
import org.apache.thrift.server.TServer;
import org.apache.thrift.server.TThreadPoolServer;
import org.apache.thrift.transport.TServerSocket;
import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

class ConfigurableTSocketTest {
    private int savedMaxMessageSize;
    private int savedMaxFrameSize;
    private int savedMaxRecursionDepth;

    @BeforeEach
    void setUp() {
        savedMaxMessageSize = Config.thrift_max_message_size;
        savedMaxFrameSize = Config.thrift_max_frame_size;
        savedMaxRecursionDepth = Config.thrift_max_recursion_depth;
    }

    @AfterEach
    void tearDown() {
        Config.thrift_max_message_size = savedMaxMessageSize;
        Config.thrift_max_frame_size = savedMaxFrameSize;
        Config.thrift_max_recursion_depth = savedMaxRecursionDepth;
    }

    private static Map<Long, TTablet> buildTabletsMap(int count) {
        Map<Long, TTablet> map = new HashMap<>(count * 2);
        for (int i = 0; i < count; i++) {
            long tabletId = 800_000_000L + i;
            TTabletInfo info = new TTabletInfo(tabletId, 10001, 70L, 0L, 100L, 1024L);
            map.put(tabletId, new TTablet(Collections.singletonList(info)));
        }
        return map;
    }

    private static Map<Long, TTabletStat> buildTabletStatsMap(int count) {
        Map<Long, TTabletStat> map = new HashMap<>(count * 2);
        for (int i = 0; i < count; i++) {
            long tabletId = 800_000_000L + i;
            TTabletStat stat = new TTabletStat(tabletId);
            stat.setData_size(4096L);
            stat.setRow_num(128L);
            stat.setVersion_count(2L);
            map.put(tabletId, stat);
        }
        return map;
    }

    @Test
    void testLargeBudgetAndUnlimitedConfig() throws Exception {
        long largeTabletMapMinBytes = 16_663_758L * 9L; // ~143 MiB (> 100 MiB default)
        try (ServerSocket ss = new ServerSocket(0)) {
            Thread acceptThread = new Thread(() -> {
                try (Socket ignored = ss.accept()) {
                    Thread.sleep(200);
                } catch (Exception ignored) {
                }
            });
            acceptThread.setDaemon(true);
            acceptThread.start();

            Config.thrift_max_message_size = 1024 * 1024 * 1024;
            try (ConfigurableTSocket sock = new ConfigurableTSocket("127.0.0.1", ss.getLocalPort(), 2000)) {
                sock.open();
                Assertions.assertDoesNotThrow(() -> sock.checkReadBytesAvailable(largeTabletMapMinBytes));

                Config.thrift_max_message_size = 100 * 1024 * 1024;
                Assertions.assertThrows(TTransportException.class,
                        () -> sock.checkReadBytesAvailable(largeTabletMapMinBytes));

                Config.thrift_max_message_size = -1;
                long beyondIntMax = 300_000_000L * 9L;
                Assertions.assertDoesNotThrow(() -> sock.checkReadBytesAvailable(beyondIntMax));
            }
        }
    }

    @Test
    void testBackendPoolHonorsDynamicMaxMessageSize() throws Exception {
        Map<Long, TTablet> tablets = buildTabletsMap(2_000);
        Map<Long, TTabletStat> stats = buildTabletStatsMap(2_000);

        BackendService.Iface handler = (BackendService.Iface) Proxy.newProxyInstance(
                BackendService.Iface.class.getClassLoader(),
                new Class<?>[] {BackendService.Iface.class},
                (proxy, method, args) -> {
                    if ("get_tablets_info".equals(method.getName())) {
                        TGetTabletsInfoResult res = new TGetTabletsInfoResult(new TStatus(TStatusCode.OK));
                        res.setReport_version(1L);
                        res.setTablets(tablets);
                        return res;
                    }
                    if ("get_tablet_stat".equals(method.getName())) {
                        TTabletStatResult res = new TTabletStatResult();
                        res.setTablets_stats(stats);
                        return res;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });

        TProcessor processor = new BackendService.Processor<>(handler);
        TServerSocket serverTransport = new TServerSocket(0);
        int port = serverTransport.getServerSocket().getLocalPort();
        TServer server = new TThreadPoolServer(new TThreadPoolServer.Args(serverTransport)
                .processor(processor)
                .protocolFactory(new TBinaryProtocol.Factory()));
        Thread serverThread = new Thread(server::serve, "test-be-thrift");
        serverThread.setDaemon(true);
        serverThread.start();

        TNetworkAddress addr = new TNetworkAddress("127.0.0.1", port);
        try {
            Config.thrift_max_message_size = 8192;
            Assertions.assertThrows(TTransportException.class, () ->
                    ThriftRPCRequestExecutor.callNoRetry(ThriftConnectionPool.backendPool, addr,
                            c -> c.get_tablets_info(new TGetTabletsInfoRequest())));
            Assertions.assertThrows(TTransportException.class, () ->
                    ThriftRPCRequestExecutor.callNoRetry(ThriftConnectionPool.backendPool, addr,
                            BackendService.Client::get_tablet_stat));

            Config.thrift_max_message_size = 1024 * 1024;
            TGetTabletsInfoResult infoRes = ThriftRPCRequestExecutor.callNoRetry(
                    ThriftConnectionPool.backendPool, addr,
                    c -> c.get_tablets_info(new TGetTabletsInfoRequest()));
            Assertions.assertEquals(2_000, infoRes.getTabletsSize());

            TTabletStatResult statRes = ThriftRPCRequestExecutor.callNoRetry(
                    ThriftConnectionPool.backendPool, addr,
                    BackendService.Client::get_tablet_stat);
            Assertions.assertEquals(2_000, statRes.getTablets_statsSize());

            // Lower limit on reused pooled connection without clearing pool.
            Config.thrift_max_message_size = 8192;
            Assertions.assertThrows(TTransportException.class, () ->
                    ThriftRPCRequestExecutor.callNoRetry(ThriftConnectionPool.backendPool, addr,
                            c -> c.get_tablets_info(new TGetTabletsInfoRequest())));

            Config.thrift_max_message_size = -1;
            TGetTabletsInfoResult unlimitedRes = ThriftRPCRequestExecutor.callNoRetry(
                    ThriftConnectionPool.backendPool, addr,
                    c -> c.get_tablets_info(new TGetTabletsInfoRequest()));
            Assertions.assertEquals(2_000, unlimitedRes.getTabletsSize());
        } finally {
            ThriftConnectionPool.backendPool.clearPool(addr);
            server.stop();
        }
    }

    @Test
    void testThriftServerHonorsDynamicMaxMessageSize() throws Exception {
        AtomicInteger receivedTablets = new AtomicInteger();
        FrontendService.Iface feHandler = (FrontendService.Iface) Proxy.newProxyInstance(
                FrontendService.Iface.class.getClassLoader(),
                new Class<?>[] {FrontendService.Iface.class},
                (proxy, method, args) -> {
                    if ("report".equals(method.getName())) {
                        TReportRequest req = (TReportRequest) args[0];
                        receivedTablets.set(req.getTabletsSize());
                        return new TMasterResult(new TStatus(TStatusCode.OK));
                    }
                    throw new UnsupportedOperationException(method.getName());
                });

        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }

        ThriftServer feServer = new ThriftServer(port, new FrontendService.Processor<>(feHandler));
        feServer.start();
        Thread.sleep(100);

        TReportRequest smallReportReq = new TReportRequest();
        smallReportReq.setBackend(new TBackend("127.0.0.1", 9060, 8040));
        smallReportReq.setTablets(buildTabletsMap(1));

        TReportRequest reportReq = new TReportRequest();
        reportReq.setBackend(new TBackend("127.0.0.1", 9060, 8040));
        reportReq.setTablets(buildTabletsMap(2_000));

        try {
            Config.thrift_max_message_size = 8192;
            try (TSocket clientSock = new ConfigurableTSocket("127.0.0.1", port, 5000)) {
                clientSock.open();
                FrontendService.Client client = new FrontendService.Client(new TBinaryProtocol(clientSock));
                Assertions.assertThrows(TException.class, () -> client.report(reportReq));
            }

            // Raise limit (both positive and -1 unlimited) while the server worker is idle on a persistent connection.
            Config.thrift_max_message_size = 8192;
            try (TSocket clientSock = new ConfigurableTSocket("127.0.0.1", port, 5000)) {
                clientSock.open();
                FrontendService.Client client = new FrontendService.Client(new TBinaryProtocol(clientSock));
                TMasterResult smallRes = client.report(smallReportReq);
                Assertions.assertEquals(TStatusCode.OK, smallRes.getStatus().getStatus_code());
                Assertions.assertEquals(1, receivedTablets.get());
                Thread.sleep(50);

                Config.thrift_max_message_size = 1024 * 1024;
                TMasterResult raisedRes = client.report(reportReq);
                Assertions.assertEquals(TStatusCode.OK, raisedRes.getStatus().getStatus_code());
                Assertions.assertEquals(2_000, receivedTablets.get());

                // Lower limit while the server thread is waiting on the persistent connection.
                Thread.sleep(50);
                Config.thrift_max_message_size = 8192;
                Assertions.assertThrows(TException.class, () -> client.report(reportReq));
            }

            Config.thrift_max_message_size = 8192;
            receivedTablets.set(0);
            try (TSocket clientSock = new ConfigurableTSocket("127.0.0.1", port, 5000)) {
                clientSock.open();
                FrontendService.Client client = new FrontendService.Client(new TBinaryProtocol(clientSock));
                Assertions.assertEquals(TStatusCode.OK, client.report(smallReportReq).getStatus().getStatus_code());
                Thread.sleep(50);

                Config.thrift_max_message_size = -1;
                TMasterResult res = client.report(reportReq);
                Assertions.assertEquals(TStatusCode.OK, res.getStatus().getStatus_code());
                Assertions.assertEquals(2_000, receivedTablets.get());
            }
        } finally {
            feServer.stop();
        }
    }

    private static class TestableConfigurableTSocket extends ConfigurableTSocket {
        TestableConfigurableTSocket(String host, int port, int timeout) throws TTransportException {
            super(host, port, timeout);
        }

        void consumeBytes(long numBytes) throws TTransportException {
            countConsumedMessageBytes(numBytes);
        }
    }

    @Test
    void testInheritedReadBudgetExpandsAndPreservesConsumedBytes() throws Exception {
        try (ServerSocket ss = new ServerSocket(0)) {
            Thread acceptThread = new Thread(() -> {
                try (Socket ignored = ss.accept()) {
                    Thread.sleep(200);
                } catch (Exception ignored) {
                }
            });
            acceptThread.setDaemon(true);
            acceptThread.start();

            Config.thrift_max_message_size = 8192;
            try (TestableConfigurableTSocket sock =
                    new TestableConfigurableTSocket("127.0.0.1", ss.getLocalPort(), 2000)) {
                sock.open();
                sock.consumeBytes(1_000);

                // Raising thrift_max_message_size expands remainingMessageSize while keeping 1_000 consumed.
                Config.thrift_max_message_size = 20_000;
                Assertions.assertDoesNotThrow(() -> sock.consumeBytes(10_000));
                Assertions.assertDoesNotThrow(() -> sock.checkReadBytesAvailable(9_000));
                Assertions.assertThrows(TTransportException.class, () -> sock.checkReadBytesAvailable(9_001));

                // updateKnownMessageSize accepts frames larger than the old 8192 limit up to the raised limit.
                Assertions.assertDoesNotThrow(() -> sock.updateKnownMessageSize(15_000));
                Assertions.assertDoesNotThrow(() -> sock.checkReadBytesAvailable(4_000));
                Assertions.assertThrows(TTransportException.class, () -> sock.checkReadBytesAvailable(4_001));

                // Lowering the global limit below the frame size immediately rejects further reads.
                Config.thrift_max_message_size = 12_000;
                Assertions.assertThrows(TTransportException.class, () -> sock.checkReadBytesAvailable(1));

                // Reset and verify raising to -1 (unlimited) expands inherited read accounting past Integer.MAX_VALUE.
                Config.thrift_max_message_size = 8192;
                sock.refreshConfiguration();
                sock.consumeBytes(2_000);
                Config.thrift_max_message_size = -1;
                Assertions.assertDoesNotThrow(() -> sock.consumeBytes(3_000_000_000L));
            }
        }
    }

    private static void sendReportWithUnknownNestedStruct(TSocket sock, int seqId, int nestedDepth) throws TException {
        TBinaryProtocol oprot = new TBinaryProtocol(sock);
        oprot.writeMessageBegin(new TMessage("report", TMessageType.CALL, seqId));
        oprot.writeStructBegin(new TStruct("report_args"));

        // Unknown field id 32000 with nested structs exercises TProtocolUtil.skip(..., getRecursionLimit()).
        oprot.writeFieldBegin(new TField("unknown_nested", TType.STRUCT, (short) 32000));
        for (int i = 0; i < nestedDepth; i++) {
            oprot.writeStructBegin(new TStruct("nested"));
            if (i < nestedDepth - 1) {
                oprot.writeFieldBegin(new TField("child", TType.STRUCT, (short) 1));
            }
        }
        for (int i = 0; i < nestedDepth; i++) {
            oprot.writeFieldStop();
            oprot.writeStructEnd();
            if (i < nestedDepth - 1) {
                oprot.writeFieldEnd();
            }
        }
        oprot.writeFieldEnd();

        // Field 1 of FrontendService.report_args is TReportRequest request.
        TReportRequest req = new TReportRequest();
        req.setBackend(new TBackend("127.0.0.1", 9060, 8040));
        oprot.writeFieldBegin(new TField("request", TType.STRUCT, (short) 1));
        req.write(oprot);
        oprot.writeFieldEnd();

        oprot.writeFieldStop();
        oprot.writeStructEnd();
        oprot.writeMessageEnd();
        sock.flush();

        TMessage reply = oprot.readMessageBegin();
        if (reply.type == TMessageType.EXCEPTION) {
            TApplicationException ex = TApplicationException.readFrom(oprot);
            oprot.readMessageEnd();
            throw ex;
        }
        Assertions.assertEquals(TMessageType.REPLY, reply.type);
        Assertions.assertEquals(seqId, reply.seqid);
        FrontendService.report_result result = new FrontendService.report_result();
        result.read(oprot);
        oprot.readMessageEnd();
        Assertions.assertEquals(TStatusCode.OK, result.getSuccess().getStatus().getStatus_code());
    }

    @Test
    void testThriftServerHonorsDynamicRecursionDepthOnIdleConnection() throws Exception {
        FrontendService.Iface feHandler = (FrontendService.Iface) Proxy.newProxyInstance(
                FrontendService.Iface.class.getClassLoader(),
                new Class<?>[] {FrontendService.Iface.class},
                (proxy, method, args) -> {
                    if ("report".equals(method.getName())) {
                        return new TMasterResult(new TStatus(TStatusCode.OK));
                    }
                    throw new UnsupportedOperationException(method.getName());
                });

        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }

        ThriftServer feServer = new ThriftServer(port, new FrontendService.Processor<>(feHandler));
        feServer.start();
        Thread.sleep(100);

        TReportRequest simpleReq = new TReportRequest();
        simpleReq.setBackend(new TBackend("127.0.0.1", 9060, 8040));

        try {
            Config.thrift_max_recursion_depth = 3;
            try (TSocket clientSock = new ConfigurableTSocket("127.0.0.1", port, 5000)) {
                clientSock.open();
                FrontendService.Client client = new FrontendService.Client(new TBinaryProtocol(clientSock));
                Assertions.assertEquals(TStatusCode.OK, client.report(simpleReq).getStatus().getStatus_code());
                Thread.sleep(50);

                // 1. Raise thrift_max_recursion_depth while persistent server connection sits idle in processor.process.
                Config.thrift_max_recursion_depth = 16;
                Assertions.assertDoesNotThrow(() -> sendReportWithUnknownNestedStruct(clientSock, 2, 6));
                Thread.sleep(50);

                // 2. Lower thrift_max_recursion_depth while the same persistent connection sits idle again.
                Config.thrift_max_recursion_depth = 3;
                Assertions.assertThrows(TException.class,
                        () -> sendReportWithUnknownNestedStruct(clientSock, 3, 6));

                // Direct protocol incrementRecursionDepth check also reflects live Config changes immediately.
                TBinaryProtocol proto = new TBinaryProtocol(clientSock);
                Config.thrift_max_recursion_depth = 2;
                proto.incrementRecursionDepth();
                proto.incrementRecursionDepth();
                Assertions.assertThrows(TProtocolException.class, proto::incrementRecursionDepth);
                proto.decrementRecursionDepth();
                proto.decrementRecursionDepth();
            }
        } finally {
            feServer.stop();
        }
    }

    @Test
    void testUnlimitedSerDes() throws Exception {
        byte[] bytes = new byte[2_000_000];
        TBinaryLiteral literal = new TBinaryLiteral(ByteBuffer.wrap(bytes));
        Config.thrift_max_message_size = -1;
        AttachmentRequest request = new AttachmentRequest();
        request.setRequest(literal);
        TBinaryLiteral out = new TBinaryLiteral();
        request.getRequest(out);
        Assertions.assertEquals(2_000_000, out.value.remaining());
    }
}
