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

import com.starrocks.common.Config;
import mockit.Expectations;
import mockit.Mocked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.xnio.StreamConnection;
import org.xnio.channels.Channels;
import org.xnio.conduits.ConduitStreamSinkChannel;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class MysqlChannelTest {

    @Mocked
    private StreamConnection conn;

    @Mocked
    private ConduitStreamSinkChannel sinkChannel;

    // @Mocked on Channels makes JMockit intercept the static writeBlocking / flushBlocking
    // calls; without it the real XNIO code would block on the mocked sink channel.
    @Mocked
    private Channels channels;

    private long originalTimeout;

    @BeforeEach
    public void setUp() {
        originalTimeout = Config.mysql_send_packet_timeout_ms;
    }

    @AfterEach
    public void tearDown() {
        Config.mysql_send_packet_timeout_ms = originalTimeout;
    }

    private MysqlChannel newChannelWithConn() {
        // Constructor reads getPeerAddress() for diagnostics; return a real InetSocketAddress.
        InetSocketAddress peer = new InetSocketAddress("127.0.0.1", 12345);
        new Expectations() {
            {
                conn.getPeerAddress();
                result = peer;
                minTimes = 0;
            }
        };
        return new MysqlChannel(conn);
    }

    @Test
    public void testRealNetSendUsesTimedWriteAndFlushWhenTimeoutConfigured() throws Exception {
        Config.mysql_send_packet_timeout_ms = 30_000L;
        MysqlChannel channel = newChannelWithConn();
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.position(buffer.limit());
        buffer.flip();

        new Expectations() {
            {
                conn.getSinkChannel();
                result = sinkChannel;
                minTimes = 1;

                Channels.writeBlocking(sinkChannel, buffer, 30_000L, TimeUnit.MILLISECONDS);
                result = 16;
                times = 1;

                Channels.flushBlocking(sinkChannel, 30_000L, TimeUnit.MILLISECONDS);
                result = true;
                times = 1;
            }
        };

        channel.realNetSend(buffer);
    }

    @Test
    public void testRealNetSendUsesUntimedWriteAndFlushWhenTimeoutDisabled() throws Exception {
        Config.mysql_send_packet_timeout_ms = 0L;
        MysqlChannel channel = newChannelWithConn();
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.position(buffer.limit());
        buffer.flip();

        new Expectations() {
            {
                conn.getSinkChannel();
                result = sinkChannel;
                minTimes = 1;

                Channels.writeBlocking(sinkChannel, buffer);
                result = 16;
                times = 1;

                Channels.flushBlocking(sinkChannel);
                times = 1;
            }
        };

        channel.realNetSend(buffer);
    }

    @Test
    public void testRealNetSendThrowsOnPartialWriteAfterTimeout() throws Exception {
        Config.mysql_send_packet_timeout_ms = 5_000L;
        MysqlChannel channel = newChannelWithConn();
        ByteBuffer buffer = ByteBuffer.allocate(100);
        buffer.position(buffer.limit());
        buffer.flip();

        new Expectations() {
            {
                conn.getSinkChannel();
                result = sinkChannel;
                minTimes = 1;

                Channels.writeBlocking(sinkChannel, buffer, 5_000L, TimeUnit.MILLISECONDS);
                result = 40; // simulate timeout after partial write
                times = 1;
            }
        };

        IOException ex = Assertions.assertThrows(IOException.class, () -> channel.realNetSend(buffer));
        Assertions.assertTrue(ex.getMessage().contains("write=40"),
                "Exception message should report bytes actually written; got: " + ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("needToWrite=100"),
                "Exception message should report bytes requested; got: " + ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("timeoutMs=5000"),
                "Exception message should include the configured timeout; got: " + ex.getMessage());
    }

    @Test
    public void testRealNetSendThrowsOnFlushTimeout() throws Exception {
        Config.mysql_send_packet_timeout_ms = 5_000L;
        MysqlChannel channel = newChannelWithConn();
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.position(buffer.limit());
        buffer.flip();

        new Expectations() {
            {
                conn.getSinkChannel();
                result = sinkChannel;
                minTimes = 1;

                Channels.writeBlocking(sinkChannel, buffer, 5_000L, TimeUnit.MILLISECONDS);
                result = 16;
                times = 1;

                Channels.flushBlocking(sinkChannel, 5_000L, TimeUnit.MILLISECONDS);
                result = false; // flush timed out
                times = 1;
            }
        };

        IOException ex = Assertions.assertThrows(IOException.class, () -> channel.realNetSend(buffer));
        Assertions.assertTrue(ex.getMessage().contains("Flush"),
                "Exception message should indicate flush failure; got: " + ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("timeoutMs=5000"),
                "Exception message should include the configured timeout; got: " + ex.getMessage());
    }

    // MysqlChannel without a socket: writes are captured
    private static class CapturingChannel extends MysqlChannel {
        private final ByteArrayOutputStream sent = new ByteArrayOutputStream();

        CapturingChannel() {
            super(null);
        }

        @Override
        public void realNetSend(ByteBuffer buffer) {
            sent.write(buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
            buffer.position(buffer.limit());
        }

        void sendPackets(int count, int length) throws IOException {
            for (int i = 0; i < count; i++) {
                sendOnePacket(ByteBuffer.allocate(length));
            }
        }

        // the sequence ids of the packets the client has received
        List<Integer> sentIds() {
            List<Integer> ids = new ArrayList<>();
            byte[] bytes = sent.toByteArray();
            for (int pos = 0; pos < bytes.length; ) {
                int length = (bytes[pos] & 0xFF) | ((bytes[pos + 1] & 0xFF) << 8) | ((bytes[pos + 2] & 0xFF) << 16);
                ids.add(bytes[pos + 3] & 0xFF);
                pos += 4 + length;
            }
            return ids;
        }
    }

    // The client refuses an answer whose sequence ids have a gap ("Packets out of order").
    private static void assertNoGap(int first, int count, List<Integer> ids) {
        Assertions.assertEquals(IntStream.range(first, first + count).mapToObj(i -> i % 256).collect(Collectors.toList()), ids);
    }

    @Test
    public void testResetGivesBackSequenceIdsOfDroppedPackets() throws IOException {
        for (int first : new int[] {1, 250}) {
            CapturingChannel channel = new CapturingChannel();
            channel.setSequenceId(first);
            channel.reset();
            // dropped twice: a query can be retried more than once
            channel.sendPackets(10, 20);
            channel.reset();
            channel.sendPackets(3, 20);
            channel.reset();
            Assertions.assertFalse(channel.isSend());

            channel.sendPackets(4, 20);
            channel.flush();
            assertNoGap(first, 4, channel.sentIds());
        }
    }

    @Test
    public void testResetKeepsSequenceIdsOfSentPackets() throws IOException {
        CapturingChannel channel = new CapturingChannel();
        channel.setSequenceId(1);
        channel.reset();
        channel.sendPackets(5, 20);
        channel.flush();
        // the next statement of a multi-statement query, first without and then with dropped packets
        channel.reset();
        channel.sendPackets(3, 20);
        channel.flush();
        channel.reset();
        channel.sendPackets(2, 20);
        channel.reset();
        channel.sendPackets(3, 20);
        channel.flush();
        assertNoGap(1, 11, channel.sentIds());
    }

    @Test
    public void testResetAfterPartOfThePacketsWasSent() throws IOException {
        CapturingChannel channel = new CapturingChannel();
        channel.setSequenceId(1);
        channel.reset();
        // 4 + 65532 bytes: the 256 KB buffer holds exactly four of them, so the fifth sends the first four
        channel.sendPackets(6, 65532);
        assertNoGap(1, 4, channel.sentIds());
        channel.reset();
        channel.sendPackets(2, 20);
        channel.flush();
        assertNoGap(1, 6, channel.sentIds());
    }
}
