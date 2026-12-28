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
import io.grpc.ForwardingServerCall.SimpleForwardingServerCall;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.RequestContext;
import org.apache.arrow.flight.auth2.Auth2Constants;
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator.AuthResult;
import org.apache.arrow.flight.grpc.MetadataAdapter;
import org.apache.arrow.flight.grpc.RequestContextAdapter;
import org.apache.arrow.flight.grpc.StatusUtils;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;

/**
 * Authenticates Arrow Flight SQL RPCs at the gRPC layer so that the transport peer address is
 * available while the StarRocks session is created.
 *
 * <p>Arrow Java 18's {@code CallHeaderAuthenticator.authenticate(CallHeaders)} API does not expose
 * the gRPC peer address. Authentication therefore has to happen in a server interceptor, where
 * {@link Grpc#TRANSPORT_ATTR_REMOTE_ADDR} is available.
 */
public class ArrowFlightSqlAuthInterceptor implements ServerInterceptor {

    private final ArrowFlightSqlAuthenticator authenticator;

    public ArrowFlightSqlAuthInterceptor(ArrowFlightSqlAuthenticator authenticator) {
        this.authenticator = authenticator;
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        final String remoteIp = getRemoteAddress(call.getAttributes());
        final AuthResult authResult;
        try {
            authResult = authenticator.authenticate(new MetadataAdapter(headers), remoteIp);
        } catch (RuntimeException e) {
            call.close(toGrpcStatus(e), new Metadata());
            return new ServerCall.Listener<ReqT>() {
            };
        }

        // Runs downstream of Arrow's ServerInterceptorAdapter, so REQUEST_CONTEXT_KEY already holds
        // the per-call RequestContextAdapter that FlightService reads CallContext.peerIdentity()
        // from. Put the session token into that instance instead of replacing the context key.
        RequestContext requestContext = RequestContextAdapter.REQUEST_CONTEXT_KEY.get();
        if (requestContext != null) {
            requestContext.put(Auth2Constants.PEER_IDENTITY_KEY, authResult.getPeerIdentity());
        }

        ServerCall<ReqT, RespT> authCall = new SimpleForwardingServerCall<ReqT, RespT>(call) {
            private boolean headersSent;

            @Override
            public void sendHeaders(Metadata responseHeaders) {
                headersSent = true;
                authResult.appendToOutgoingHeaders(new MetadataAdapter(responseHeaders));
                super.sendHeaders(responseHeaders);
            }

            @Override
            public void close(Status status, Metadata trailers) {
                if (!headersSent) {
                    authResult.appendToOutgoingHeaders(new MetadataAdapter(trailers));
                }
                super.close(status, trailers);
            }
        };
        return next.startCall(authCall, headers);
    }

    static String getRemoteAddress(Attributes attributes) {
        SocketAddress address = attributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR);
        if (address instanceof InetSocketAddress) {
            InetSocketAddress inetSocketAddress = (InetSocketAddress) address;
            InetAddress inetAddress = inetSocketAddress.getAddress();
            return inetAddress == null ? inetSocketAddress.getHostString() : inetAddress.getHostAddress();
        }
        return address == null ? "" : address.toString();
    }

    private static Status toGrpcStatus(RuntimeException e) {
        if (e instanceof FlightRuntimeException) {
            return StatusUtils.toGrpcStatus(((FlightRuntimeException) e).status());
        }
        return Status.UNAUTHENTICATED.withDescription(e.getMessage()).withCause(e);
    }
}
