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

package com.starrocks.service.arrow.flight.sql;

import com.starrocks.qe.GlobalVariable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.service.arrow.flight.sql.auth2.ArrowFlightSqlAuthenticator;
import com.starrocks.service.arrow.flight.sql.session.ArrowFlightSqlSessionManager;
import com.starrocks.system.Frontend;
import org.apache.arrow.flight.CallHeaders;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.auth2.Auth2Constants;
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ArrowFlightSqlAuthenticatorTest {

    @Test
    void testAuthenticate_withBearerToken() {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        CallHeaders headers = mock(CallHeaders.class);
        when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BEARER_PREFIX + "token-123");

        CallHeaderAuthenticator.AuthResult result = authenticator.authenticate(headers);

        assertEquals("token-123", result.getPeerIdentity());

        CallHeaders outgoing = mock(CallHeaders.class);
        result.appendToOutgoingHeaders(outgoing);
        verify(outgoing).insert(Auth2Constants.AUTHORIZATION_HEADER, Auth2Constants.BEARER_PREFIX + "token-123");
    }

    @Test
    void testASessionTokenFromATwoDotHostIsNotMistakenForAJwt() {
        // With the proxy on the session token is "host|uuid". A host name with two dots has as
        // many dots as a JWT, and used to be sent down the JWT path, where every user - Basic
        // included - then failed on the request after the handshake.
        String sessionToken = "fe1.example.com|9d2c4e6a-1b3f-4a5d-8e7c-0f1a2b3c4d5e";
        assertFalse(ArrowFlightSqlAuthenticator.isJwt(sessionToken));
        assertFalse(ArrowFlightSqlAuthenticator.isJwt("9d2c4e6a-1b3f-4a5d-8e7c-0f1a2b3c4d5e"));
        assertTrue(ArrowFlightSqlAuthenticator.isJwt("eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJoYXJib3IifQ.c2ln-bmF0_dXJl"));
        assertFalse(ArrowFlightSqlAuthenticator.isJwt("a.b.c|9d2c4e6a"), "a \"|\" always means a session token");

        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);
        CallHeaders headers = mock(CallHeaders.class);
        when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BEARER_PREFIX + sessionToken);

        assertEquals(sessionToken, authenticator.authenticate(headers).getPeerIdentity());
        verify(sessionManager).validateToken(sessionToken);
        verify(sessionManager, never()).initializeSessionWithJwt(any(), any());
    }

    @Test
    void testAuthenticate_withJwtBearer() {
        // A JWT-format Bearer (header.payload.signature, two dots) is an IdP token: it is verified
        // and exchanged for an internal session token via initializeSessionWithJwt; that minted
        // token becomes the peer identity (so subsequent RPCs reuse the session, like the Basic
        // path). A UUID token has no dots and takes the existing validateToken fast path instead.
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        String jwt = "header.payload.signature";
        when(sessionManager.initializeSessionWithJwt(jwt, "0.0.0.0")).thenReturn("session-uuid-1");

        CallHeaders headers = mock(CallHeaders.class);
        when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BEARER_PREFIX + jwt);

        CallHeaderAuthenticator.AuthResult result = authenticator.authenticate(headers);

        assertEquals("session-uuid-1", result.getPeerIdentity());
        verify(sessionManager).initializeSessionWithJwt(jwt, "0.0.0.0");
    }

    @Test
    void testAuthenticate_withBasicAuth() {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = spy(new ArrowFlightSqlAuthenticator(sessionManager));

        CallHeaders headers = mock(CallHeaders.class);
        when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn("Basic abc123");

        CallHeaderAuthenticator.AuthResult mockResult = mock(CallHeaderAuthenticator.AuthResult.class);
        doReturn(mockResult).when(authenticator).validateBasicAuth(headers, null);

        CallHeaderAuthenticator.AuthResult result = authenticator.authenticate(headers);
        assertEquals(mockResult, result);
    }

    @Test
    void testAuthenticate_withBasicAuthUsesRemoteAddress() {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        CallHeaders headers = mock(CallHeaders.class);
        String credential = Base64.getEncoder().encodeToString("user:pass".getBytes(StandardCharsets.UTF_8));
        when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BASIC_PREFIX + credential);
        when(sessionManager.initializeSession("user", "10.10.1.2", "pass")).thenReturn("token-remote");

        CallHeaderAuthenticator.AuthResult result = authenticator.authenticate(headers, "10.10.1.2");

        assertEquals("token-remote", result.getPeerIdentity());
        verify(sessionManager).initializeSession("user", "10.10.1.2", "pass");
    }

    @Test
    void testAuthenticate_withBasicAuthWithoutRemoteAddress() {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        CallHeaders headers = mock(CallHeaders.class);
        String credential = Base64.getEncoder().encodeToString("user:pa:ss".getBytes(StandardCharsets.UTF_8));
        when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BASIC_PREFIX + credential);
        when(sessionManager.initializeSession("user", "0.0.0.0", "pa:ss")).thenReturn("token-unknown");

        CallHeaderAuthenticator.AuthResult result = authenticator.authenticate(headers);

        assertEquals("token-unknown", result.getPeerIdentity());
        CallHeaders outgoing = mock(CallHeaders.class);
        result.appendToOutgoingHeaders(outgoing);
        verify(outgoing).insert(Auth2Constants.AUTHORIZATION_HEADER, Auth2Constants.BEARER_PREFIX + "token-unknown");
    }

    @Test
    void testAuthenticate_withMalformedBasicAuth() {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        CallHeaders noColon = mock(CallHeaders.class);
        String credential = Base64.getEncoder().encodeToString("user".getBytes(StandardCharsets.UTF_8));
        when(noColon.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BASIC_PREFIX + credential);
        FlightRuntimeException e1 = assertThrows(FlightRuntimeException.class,
                () -> authenticator.authenticate(noColon, "10.10.1.2"));
        assertEquals(CallStatus.UNAUTHENTICATED.code(), e1.status().code());

        CallHeaders notBase64 = mock(CallHeaders.class);
        when(notBase64.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BASIC_PREFIX + "!!!");
        FlightRuntimeException e2 = assertThrows(FlightRuntimeException.class,
                () -> authenticator.authenticate(notBase64, "10.10.1.2"));
        assertEquals(CallStatus.UNAUTHENTICATED.code(), e2.status().code());

        CallHeaders noAuth = mock(CallHeaders.class);
        FlightRuntimeException e3 = assertThrows(FlightRuntimeException.class,
                () -> authenticator.authenticate(noAuth, "10.10.1.2"));
        assertEquals(CallStatus.UNAUTHENTICATED.code(), e3.status().code());
        verify(sessionManager, never()).initializeSession(any(), any(), any());
    }

    @Test
    void testAuthenticate_withJwtBearerUsesRemoteAddress() {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        String jwt = "header.payload.signature";
        when(sessionManager.initializeSessionWithJwt(jwt, "10.10.1.2")).thenReturn("session-uuid-2");

        CallHeaders headers = mock(CallHeaders.class);
        when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BEARER_PREFIX + jwt);

        CallHeaderAuthenticator.AuthResult result = authenticator.authenticate(headers, "10.10.1.2");

        assertEquals("session-uuid-2", result.getPeerIdentity());
        verify(sessionManager).initializeSessionWithJwt(jwt, "10.10.1.2");
    }

    @Test
    void testAuthenticate_withSessionTokenKeepsRemoteAddressOfSession() {
        // With the proxy on, a request for a session of this FE can come from another FE, so the
        // address recorded when the session was opened must not be overwritten.
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        CallHeaders headers = mock(CallHeaders.class);
        when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BEARER_PREFIX + "token-123");

        CallHeaderAuthenticator.AuthResult result = authenticator.authenticate(headers, "10.10.1.3");

        assertEquals("token-123", result.getPeerIdentity());
        verify(sessionManager).validateToken("token-123");
        verify(sessionManager, never()).validateAndGetConnectContext(any());
    }

    @Test
    void testValidateBearerToken_invalid() {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        doThrow(new IllegalArgumentException("Invalid token")).when(sessionManager).validateToken("bad-token");

        try (MockedStatic<GlobalVariable> mockedStatic = mockStatic(GlobalVariable.class)) {
            mockedStatic.when(GlobalVariable::isArrowFlightProxyEnabled).thenReturn(false);

            CallHeaders headers = mock(CallHeaders.class);
            when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BEARER_PREFIX + "bad-token");

            RuntimeException ex = assertThrows(RuntimeException.class, () -> authenticator.authenticate(headers));
            assertTrue(ex.getMessage().contains("Invalid token"));
        }
    }

    @Test
    void testValidateBearerToken_unknownTokenAllowedWhenProxyEnabledAndValidFe() {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        // Token from valid remote FE, not found in local cache
        String remoteToken = "10.0.6.7|some-uuid";
        doThrow(new IllegalArgumentException("Invalid token")).when(sessionManager).validateToken(remoteToken);

        try (MockedStatic<GlobalVariable> mockedGlobalVar = mockStatic(GlobalVariable.class);
                MockedStatic<GlobalStateMgr> mockedGlobalState = mockStatic(GlobalStateMgr.class)) {

            mockedGlobalVar.when(GlobalVariable::isArrowFlightProxyEnabled).thenReturn(true);

            // Mock FE list to include the remote FE
            GlobalStateMgr mockGlobalState = mock(GlobalStateMgr.class);
            NodeMgr mockNodeMgr = mock(NodeMgr.class);
            Frontend mockFe = mock(Frontend.class);
            mockedGlobalState.when(GlobalStateMgr::getCurrentState).thenReturn(mockGlobalState);
            when(mockGlobalState.getNodeMgr()).thenReturn(mockNodeMgr);
            when(mockNodeMgr.getFrontends(null)).thenReturn(List.of(mockFe));
            when(mockFe.getHost()).thenReturn("10.0.6.7");

            CallHeaders headers = mock(CallHeaders.class);
            when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BEARER_PREFIX + remoteToken);

            // Token allowed through because FE host is valid
            CallHeaderAuthenticator.AuthResult result = authenticator.authenticate(headers);
            assertEquals(remoteToken, result.getPeerIdentity());
        }
    }

    @Test
    void testValidateBearerToken_unknownTokenRejectedWhenInvalidFe() {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        // Token from unknown FE, not found in local cache
        String maliciousToken = "malicious.host|some-uuid";
        doThrow(new IllegalArgumentException("Invalid token")).when(sessionManager).validateToken(maliciousToken);

        try (MockedStatic<GlobalVariable> mockedGlobalVar = mockStatic(GlobalVariable.class);
                MockedStatic<GlobalStateMgr> mockedGlobalState = mockStatic(GlobalStateMgr.class)) {

            mockedGlobalVar.when(GlobalVariable::isArrowFlightProxyEnabled).thenReturn(true);

            // Mock FE list that does NOT include the malicious host
            GlobalStateMgr mockGlobalState = mock(GlobalStateMgr.class);
            NodeMgr mockNodeMgr = mock(NodeMgr.class);
            Frontend mockFe = mock(Frontend.class);
            mockedGlobalState.when(GlobalStateMgr::getCurrentState).thenReturn(mockGlobalState);
            when(mockGlobalState.getNodeMgr()).thenReturn(mockNodeMgr);
            when(mockNodeMgr.getFrontends(null)).thenReturn(List.of(mockFe));
            when(mockFe.getHost()).thenReturn("10.0.1.107");  // Different host

            CallHeaders headers = mock(CallHeaders.class);
            when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BEARER_PREFIX + maliciousToken);

            // Token rejected because FE host is not valid
            assertThrows(RuntimeException.class, () -> authenticator.authenticate(headers));
        }
    }

    @Test
    void testValidateBearerToken_unknownLocalTokenRejectedWhenProxyEnabled() {
        // first call after JWT expiry, then a retry once the session is gone
        String[] messages = {"bearer token [10.0.6.7|some-uuid] is no longer valid: the credential it was opened " +
                "with has expired, please authenticate again", "invalid bearer token [10.0.6.7|some-uuid]"};
        for (String message : messages) {
            assertLocalTokenRejected(message);
        }
    }

    private void assertLocalTokenRejected(String message) {
        ArrowFlightSqlSessionManager sessionManager = mock(ArrowFlightSqlSessionManager.class);
        ArrowFlightSqlAuthenticator authenticator = new ArrowFlightSqlAuthenticator(sessionManager);

        String localToken = "10.0.6.7|some-uuid";
        doThrow(new IllegalArgumentException(message)).when(sessionManager).validateToken(localToken);
        when(sessionManager.isLocalToken(localToken)).thenReturn(true);

        try (MockedStatic<GlobalVariable> mockedGlobalVar = mockStatic(GlobalVariable.class);
                MockedStatic<GlobalStateMgr> mockedGlobalState = mockStatic(GlobalStateMgr.class)) {
            mockedGlobalVar.when(GlobalVariable::isArrowFlightProxyEnabled).thenReturn(true);

            GlobalStateMgr mockGlobalState = mock(GlobalStateMgr.class);
            NodeMgr mockNodeMgr = mock(NodeMgr.class);
            Frontend mockFe = mock(Frontend.class);
            mockedGlobalState.when(GlobalStateMgr::getCurrentState).thenReturn(mockGlobalState);
            when(mockGlobalState.getNodeMgr()).thenReturn(mockNodeMgr);
            when(mockNodeMgr.getFrontends(null)).thenReturn(List.of(mockFe));
            when(mockFe.getHost()).thenReturn("10.0.6.7");

            CallHeaders headers = mock(CallHeaders.class);
            when(headers.get(Auth2Constants.AUTHORIZATION_HEADER)).thenReturn(Auth2Constants.BEARER_PREFIX + localToken);

            FlightRuntimeException e = assertThrows(FlightRuntimeException.class, () -> authenticator.authenticate(headers));
            assertEquals(CallStatus.UNAUTHENTICATED.code(), e.status().code());
            assertEquals(message, e.status().description());
        }
    }
}
