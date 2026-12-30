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

import com.starrocks.common.Config;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static com.starrocks.service.arrow.flight.sql.ArrowFlightSqlServiceImpl.newClient;
import static com.starrocks.service.arrow.flight.sql.ArrowFlightTestSupport.ping;
import static com.starrocks.service.arrow.flight.sql.ArrowFlightTestSupport.startPingServer;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ArrowFlightSqlTlsConfigTest {

    @TempDir
    Path tempDir;

    private BufferAllocator allocator;
    private ArrowFlightTestSupport.PemFiles pem;
    private String cert;
    private String key;

    @BeforeEach
    public void setUp() throws Exception {
        allocator = new RootAllocator();
        pem = ArrowFlightTestSupport.generateSelfSignedCertificate(tempDir, "server");
        cert = pem.cert.toString();
        key = pem.key.toString();
    }

    @AfterEach
    public void tearDown() {
        Config.arrow_flight_ssl_enable = false;
        Config.arrow_flight_ssl_cert_file = "";
        Config.arrow_flight_ssl_key_file = "";
        Config.arrow_flight_ssl_ca_cert_file = "";
        Config.arrow_flight_ssl_require_client_auth = false;
        allocator.close();
    }

    @Test
    public void testFromConfigIsNullWhenDisabled() {
        Config.arrow_flight_ssl_enable = false;
        Config.arrow_flight_ssl_cert_file = "/does/not/matter";

        assertNull(ArrowFlightSqlTlsConfig.fromConfig());
    }

    @Test
    public void testFromConfigWhenEnabled() {
        Config.arrow_flight_ssl_enable = true;
        Config.arrow_flight_ssl_cert_file = cert;
        Config.arrow_flight_ssl_key_file = key;

        assertNotNull(ArrowFlightSqlTlsConfig.fromConfig());

        // enabling TLS without a certificate must not fall back to plaintext
        Config.arrow_flight_ssl_cert_file = "";
        assertThrows(IllegalArgumentException.class, ArrowFlightSqlTlsConfig::fromConfig);
    }

    @Test
    public void testCertificateAndKeyAreRequired() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig("", key, "", false));
        assertTrue(e.getMessage().contains("arrow_flight_ssl_cert_file must be set"), e.getMessage());

        e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(cert, null, "", false));
        assertTrue(e.getMessage().contains("arrow_flight_ssl_key_file must be set"), e.getMessage());

        String missing = tempDir.resolve("missing.key").toString();
        e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(cert, missing, "", false));
        assertTrue(e.getMessage().contains("arrow_flight_ssl_key_file '" + missing + "' is not a readable file"),
                e.getMessage());

        e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(cert, key, missing, false));
        assertTrue(e.getMessage().contains("arrow_flight_ssl_ca_cert_file '" + missing + "' is not a readable file"),
                e.getMessage());
    }

    // gRPC reads only PKCS#8 keys, so a PKCS#1 one is converted when it is read
    @Test
    public void testPkcs1Key() throws Exception {
        Path pkcs1 = ArrowFlightTestSupport.writePkcs1Key(pem, tempDir.resolve("pkcs1.key"));
        ArrowFlightSqlTlsConfig tls = new ArrowFlightSqlTlsConfig(cert, pkcs1.toString(), cert, false);

        try (FlightServer server = startPingServer(allocator, tls);
                FlightClient client = newClient(allocator, "localhost", server.getPort(), tls)) {
            assertEquals("pong", ping(client));
        }
    }

    // What can't be used must stop the FE from starting, not fail the handshakes later
    @Test
    public void testFilesAreCheckedWhenRead() throws Exception {
        Path garbage = tempDir.resolve("garbage.pem");
        Files.writeString(garbage, "-----BEGIN RSA PRIVATE KEY-----\nAAAA\n-----END RSA PRIVATE KEY-----\n");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(cert, garbage.toString(), "", false));
        assertTrue(e.getMessage().contains("Can't use arrow_flight_ssl_cert_file '" + cert
                + "' with arrow_flight_ssl_key_file '" + garbage + "'"), e.getMessage());

        // the key of another certificate
        ArrowFlightTestSupport.PemFiles other = ArrowFlightTestSupport.generateSelfSignedCertificate(tempDir, "other");
        e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(cert, other.key.toString(), "", false));
        assertTrue(e.getMessage().contains("Private key does not match"), e.getMessage());

        // a certificate that has expired, or is not valid yet
        ArrowFlightTestSupport.PemFiles expired =
                ArrowFlightTestSupport.generateSelfSignedCertificate(tempDir, "expired", "-3d");
        e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(expired.cert.toString(), expired.key.toString(), "", false));
        assertTrue(e.getMessage().contains("certificate is expired"), e.getMessage());
        ArrowFlightTestSupport.PemFiles future =
                ArrowFlightTestSupport.generateSelfSignedCertificate(tempDir, "future", "+1d");
        e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(future.cert.toString(), future.key.toString(), "", false));
        assertTrue(e.getMessage().contains("certificate is not yet valid"), e.getMessage());

        // a certificate that is valid, in a chain with a CA certificate that has expired: clients refuse the chain
        ArrowFlightTestSupport.PemFiles expiredCa =
                ArrowFlightTestSupport.generateCertificateWithCa(tempDir, "expired-ca", "-3d");
        e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(expiredCa.cert.toString(), expiredCa.key.toString(), "", false));
        assertTrue(e.getMessage().contains("Certificate CN=test CA of the chain is expired"), e.getMessage());
        ArrowFlightTestSupport.PemFiles validCa = ArrowFlightTestSupport.generateCertificateWithCa(tempDir, "ca", "-1d");
        assertNotNull(new ArrowFlightSqlTlsConfig(validCa.cert.toString(), validCa.key.toString(), "", false));

        // a CA file without certificates, also when client certificates are not required: it is used to verify other FEs
        e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(cert, key, key, false));
        assertTrue(e.getMessage().contains("Can't use arrow_flight_ssl_ca_cert_file '" + key + "': it holds no PEM "
                + "certificate"), e.getMessage());
    }

    @Test
    public void testClientAuthNeedsCaFile() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new ArrowFlightSqlTlsConfig(cert, key, "", true));
        assertTrue(e.getMessage().contains("arrow_flight_ssl_ca_cert_file must be set"), e.getMessage());
    }

    @Test
    public void testTls() throws Exception {
        // the self-signed certificate is its own CA
        ArrowFlightSqlTlsConfig tls = new ArrowFlightSqlTlsConfig(cert, key, cert, false);

        try (FlightServer server = startPingServer(allocator, tls);
                FlightClient client = newClient(allocator, "localhost", server.getPort(), tls)) {
            assertEquals("pong", ping(client));

            // a plaintext client can't talk to a TLS server
            try (FlightClient plaintext = FlightClient.builder(allocator,
                    Location.forGrpcInsecure("localhost", server.getPort())).build()) {
                assertThrows(FlightRuntimeException.class, () -> ping(plaintext));
            }

            // a client that doesn't trust the certificate is refused
            try (FlightClient untrusting = FlightClient.builder(allocator,
                    Location.forGrpcTls("localhost", server.getPort())).build()) {
                assertThrows(FlightRuntimeException.class, () -> ping(untrusting));
            }
        }
    }

    @Test
    public void testMutualTls() throws Exception {
        ArrowFlightSqlTlsConfig mutual = new ArrowFlightSqlTlsConfig(cert, key, cert, true);

        try (FlightServer server = startPingServer(allocator, mutual);
                FlightClient client = newClient(allocator, "localhost", server.getPort(), mutual)) {
            // the client presents the certificate of this FE
            assertEquals("pong", ping(client));

            // a client that trusts the server but presents no certificate is refused
            ArrowFlightSqlTlsConfig withoutClientCert = new ArrowFlightSqlTlsConfig(cert, key, cert, false);
            try (FlightClient anonymous = newClient(allocator, "localhost", server.getPort(), withoutClientCert)) {
                assertThrows(FlightRuntimeException.class, () -> ping(anonymous));
            }
        }
    }

    // The files are read once. The server and the clients to other FEs keep using what was read, even if the files are
    // replaced or removed later: they all change together when the FE restarts.
    @Test
    public void testFilesAreReadOnce() throws Exception {
        ArrowFlightSqlTlsConfig mutual = new ArrowFlightSqlTlsConfig(cert, key, cert, true);
        Files.delete(pem.cert);
        Files.delete(pem.key);

        try (FlightServer server = startPingServer(allocator, mutual);
                FlightClient client = newClient(allocator, "localhost", server.getPort(), mutual)) {
            assertEquals("pong", ping(client));
        }
    }
}
