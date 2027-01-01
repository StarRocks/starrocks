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

import com.starrocks.mysql.MysqlCapability;
import com.starrocks.mysql.MysqlChannel;
import com.starrocks.mysql.MysqlCommand;
import com.starrocks.mysql.MysqlSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

// Covers when the FE appends the trailing query_id result set (enable_return_query_id) and its wire format.
public class ConnectProcessorReturnQueryIdTest {

    private ConnectContext ctx;
    private SessionVariable sessionVariable;
    private QueryState state;
    private MysqlChannel channel;
    private final UUID queryId = UUID.randomUUID();

    @BeforeEach
    public void setUp() {
        ctx = mock(ConnectContext.class);
        sessionVariable = mock(SessionVariable.class);
        state = new QueryState();
        state.setEof();
        channel = mock(MysqlChannel.class);
        when(ctx.getSessionVariable()).thenReturn(sessionVariable);
        when(sessionVariable.isEnableReturnQueryId()).thenReturn(true);
        when(ctx.getClientCapability()).thenReturn(MysqlCapability.DEFAULT_CAPABILITY);
        when(ctx.isArrowFlightSql()).thenReturn(false);
        when(ctx.getCommand()).thenReturn(MysqlCommand.COM_QUERY);
        when(ctx.getState()).thenReturn(state);
        when(ctx.getQueryId()).thenReturn(queryId);
        when(ctx.getSerializer()).thenReturn(MysqlSerializer.newInstance());
        when(ctx.getMysqlChannel()).thenReturn(channel);
    }

    @Test
    public void testAppendsForResultSetQueryWhenEnabled() {
        assertTrue(new ConnectProcessor(ctx).shouldAppendQueryIdResultSet());
    }

    @Test
    public void testSkipsWhenVariableOff() {
        when(sessionVariable.isEnableReturnQueryId()).thenReturn(false);
        assertFalse(new ConnectProcessor(ctx).shouldAppendQueryIdResultSet());
    }

    @Test
    public void testSkipsWhenClientDidNotNegotiateMultiResults() {
        when(ctx.getClientCapability()).thenReturn(new MysqlCapability(0));
        assertFalse(new ConnectProcessor(ctx).shouldAppendQueryIdResultSet());
    }

    @Test
    public void testSkipsForArrowFlightSql() {
        when(ctx.isArrowFlightSql()).thenReturn(true);
        assertFalse(new ConnectProcessor(ctx).shouldAppendQueryIdResultSet());
    }

    @Test
    public void testSkipsForBinaryProtocol() {
        when(ctx.getCommand()).thenReturn(MysqlCommand.COM_STMT_EXECUTE);
        assertFalse(new ConnectProcessor(ctx).shouldAppendQueryIdResultSet());
    }

    @Test
    public void testSkipsAfterError() {
        state.setError("boom");
        assertFalse(new ConnectProcessor(ctx).shouldAppendQueryIdResultSet());
    }

    @Test
    public void testSkipsForOkTerminatedStatement() {
        state.setOk();
        assertFalse(new ConnectProcessor(ctx).shouldAppendQueryIdResultSet());
    }

    @Test
    public void testSkipsWithoutQueryId() {
        when(ctx.getQueryId()).thenReturn(null);
        assertFalse(new ConnectProcessor(ctx).shouldAppendQueryIdResultSet());
    }

    @Test
    public void testSendsOneColumnOneRowResultSet() throws Exception {
        new ConnectProcessor(ctx).sendQueryIdResultSet(queryId.toString());

        ArgumentCaptor<ByteBuffer> packets = ArgumentCaptor.forClass(ByteBuffer.class);
        // column count, column definition, EOF, row, EOF
        verify(channel, times(5)).sendOnePacket(packets.capture());
        verify(channel).flush();
        List<ByteBuffer> sent = packets.getAllValues();
        assertEquals(1, sent.get(0).get(0));
        String row = new String(sent.get(3).array(), 0, sent.get(3).limit(), StandardCharsets.UTF_8);
        assertTrue(row.contains(queryId.toString()), row);
    }
}
