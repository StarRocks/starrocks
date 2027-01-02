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

package com.starrocks.service.arrow.flight.sql.auth2;

import io.grpc.Attributes;
import io.grpc.Context;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.Status;
import io.grpc.netty.NettyServerBuilder;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallHeaders;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.auth2.Auth2Constants;
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator.AuthResult;
import org.apache.arrow.flight.grpc.MetadataAdapter;
import org.apache.arrow.flight.grpc.RequestContextAdapter;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ArrowFlightSqlAuthInterceptorTest {

    private static final Metadata.Key<String> AUTHORIZATION_KEY =
            Metadata.Key.of(Auth2Constants.AUTHORIZATION_HEADER, Metadata.ASCII_STRING_MARSHALLER);

    private static AuthResult tokenAuthResult(String token) {
        return new AuthResult() {
            @Override
            public String getPeerIdentity() {
                return token;
            }

            @Override
            public void appendToOutgoingHeaders(CallHeaders outgoingHeaders) {
                outgoingHeaders.insert(Auth2Constants.AUTHORIZATION_HEADER,
                        Auth2Constants.BEARER_PREFIX + token);
            }
        };
    }

    @Test
    void testInterceptCallUsesTransportRemoteAddress() {
        ArrowFlightSqlAuthenticator authenticator = mock(ArrowFlightSqlAuthenticator.class);
        ArrowFlightSqlAuthInterceptor interceptor = new ArrowFlightSqlAuthInterceptor(authenticator);
        ServerCall<Object, Object> call = mock(ServerCall.class);
        ServerCallHandler<Object, Object> next = mock(ServerCallHandler.class);
        ServerCall.Listener<Object> listener = mock(ServerCall.Listener.class);
        AuthResult authResult = tokenAuthResult("token-123");

        Attributes attributes = Attributes.newBuilder()
                .set(Grpc.TRANSPORT_ATTR_REMOTE_ADDR, new InetSocketAddress("10.10.1.2", 12345))
                .build();
        when(call.getAttributes()).thenReturn(attributes);
        when(authenticator.authenticate(any(CallHeaders.class), eq("10.10.1.2"))).thenReturn(authResult);
        when(next.startCall(any(), any())).thenReturn(listener);

        Metadata headers = new Metadata();
        headers.put(AUTHORIZATION_KEY, Auth2Constants.BEARER_PREFIX + "token-123");
        RequestContextAdapter arrowRequestContext = new RequestContextAdapter();
        Context context = Context.current().withValue(RequestContextAdapter.REQUEST_CONTEXT_KEY, arrowRequestContext);

        context.run(() -> interceptor.interceptCall(call, headers, next));
        verify(authenticator).authenticate(any(CallHeaders.class), eq("10.10.1.2"));

        ArgumentCaptor<ServerCall<Object, Object>> callCaptor = ArgumentCaptor.forClass(ServerCall.class);
        verify(next).startCall(callCaptor.capture(), eq(headers));
        Metadata responseHeaders = new Metadata();
        callCaptor.getValue().sendHeaders(responseHeaders);
        assertEquals(Auth2Constants.BEARER_PREFIX + "token-123", responseHeaders.get(AUTHORIZATION_KEY));
    }

    @Test
    void testInterceptCallPopulatesExistingRequestContext() {
        ArrowFlightSqlAuthenticator authenticator = mock(ArrowFlightSqlAuthenticator.class);
        ArrowFlightSqlAuthInterceptor interceptor = new ArrowFlightSqlAuthInterceptor(authenticator);
        ServerCall<Object, Object> call = mock(ServerCall.class);
        ServerCallHandler<Object, Object> next = mock(ServerCallHandler.class);
        when(call.getAttributes()).thenReturn(Attributes.newBuilder()
                .set(Grpc.TRANSPORT_ATTR_REMOTE_ADDR, new InetSocketAddress("10.10.1.2", 12345))
                .build());
        when(authenticator.authenticate(any(MetadataAdapter.class), eq("10.10.1.2")))
                .thenReturn(tokenAuthResult("token-123"));
        when(next.startCall(any(), any())).thenReturn(mock(ServerCall.Listener.class));

        RequestContextAdapter arrowRequestContext = new RequestContextAdapter();
        Context context = Context.current().withValue(RequestContextAdapter.REQUEST_CONTEXT_KEY, arrowRequestContext);
        context.run(() -> interceptor.interceptCall(call, new Metadata(), next));

        assertEquals("token-123", arrowRequestContext.get(Auth2Constants.PEER_IDENTITY_KEY));
    }

    @Test
    void testInterceptCallClosesOnAuthenticationFailure() {
        ArrowFlightSqlAuthenticator authenticator = mock(ArrowFlightSqlAuthenticator.class);
        ArrowFlightSqlAuthInterceptor interceptor = new ArrowFlightSqlAuthInterceptor(authenticator);
        ServerCall<Object, Object> call = mock(ServerCall.class);
        ServerCallHandler<Object, Object> next = mock(ServerCallHandler.class);

        when(call.getAttributes()).thenReturn(Attributes.newBuilder()
                .set(Grpc.TRANSPORT_ATTR_REMOTE_ADDR, new InetSocketAddress("10.10.1.2", 12345))
                .build());
        when(authenticator.authenticate(any(CallHeaders.class), eq("10.10.1.2")))
                .thenThrow(CallStatus.UNAUTHENTICATED.withDescription("bad credentials").toRuntimeException());

        interceptor.interceptCall(call, new Metadata(), next);

        verify(call).close(argThat(status -> status.getCode() == Status.Code.UNAUTHENTICATED &&
                "bad credentials".equals(status.getDescription())), any(Metadata.class));
    }

    @Test
    void testGetRemoteAddressWithoutTransportAttribute() {
        assertEquals("", ArrowFlightSqlAuthInterceptor.getRemoteAddress(Attributes.EMPTY));
    }

    /**
     * Runs a real FlightServer with the same interceptor registration as ArrowFlightSqlService,
     * so Arrow's own ServerInterceptorAdapter runs in the chain. Verifies that
     * CallContext.peerIdentity() still supplies the session token to RPC handlers.
     */
    @Test
    void testEndToEndPeerIdentityAndRemoteIpSurviveArrowInterceptorChain() throws Exception {
        ArrowFlightSqlAuthenticator authenticator = mock(ArrowFlightSqlAuthenticator.class);
        AtomicReference<String> capturedRemoteIp = new AtomicReference<>();
        when(authenticator.authenticate(any(CallHeaders.class), any())).thenAnswer(invocation -> {
            capturedRemoteIp.set(invocation.getArgument(1));
            return tokenAuthResult("session-token-xyz");
        });

        NoOpFlightProducer producer = new NoOpFlightProducer() {
            @Override
            public void doAction(FlightProducer.CallContext context, Action action,
                                 StreamListener<Result> listener) {
                listener.onNext(new Result(context.peerIdentity().getBytes(StandardCharsets.UTF_8)));
                listener.onCompleted();
            }
        };

        BufferAllocator allocator = new RootAllocator();
        try (FlightServer server = FlightServer.builder(allocator,
                Location.forGrpcInsecure("127.0.0.1", 0), producer)
                .transportHint("grpc.builderConsumer",
                        (Consumer<NettyServerBuilder>) b -> b.intercept(new ArrowFlightSqlAuthInterceptor(authenticator)))
                .setMaxHeaderListSize(8 * 1024 * 1024)
                .build()) {
            server.start();
            try (FlightClient client = FlightClient.builder(allocator,
                    Location.forGrpcInsecure("127.0.0.1", server.getPort())).build()) {
                Iterator<Result> results = client.doAction(new Action("peer-identity", new byte[0]));
                String identity = new String(results.next().getBody(), StandardCharsets.UTF_8);
                assertEquals("session-token-xyz", identity);
                assertEquals("127.0.0.1", capturedRemoteIp.get());
            }
        } finally {
            allocator.close();
        }
    }

    @Test
    void testEndToEndAuthenticationFailureReturnsUnauthenticated() throws Exception {
        ArrowFlightSqlAuthenticator authenticator = mock(ArrowFlightSqlAuthenticator.class);
        when(authenticator.authenticate(any(CallHeaders.class), any()))
                .thenThrow(CallStatus.UNAUTHENTICATED.withDescription("bad credentials").toRuntimeException());

        BufferAllocator allocator = new RootAllocator();
        try (FlightServer server = FlightServer.builder(allocator,
                Location.forGrpcInsecure("127.0.0.1", 0), new NoOpFlightProducer())
                .transportHint("grpc.builderConsumer",
                        (Consumer<NettyServerBuilder>) b -> b.intercept(new ArrowFlightSqlAuthInterceptor(authenticator)))
                .setMaxHeaderListSize(8 * 1024 * 1024)
                .build()) {
            server.start();
            try (FlightClient client = FlightClient.builder(allocator,
                    Location.forGrpcInsecure("127.0.0.1", server.getPort())).build()) {
                FlightRuntimeException e = assertThrows(FlightRuntimeException.class,
                        () -> client.doAction(new Action("peer-identity", new byte[0])).hasNext());
                assertEquals(FlightStatusCode.UNAUTHENTICATED, e.status().code());
            }
        } finally {
            allocator.close();
        }
    }
}
