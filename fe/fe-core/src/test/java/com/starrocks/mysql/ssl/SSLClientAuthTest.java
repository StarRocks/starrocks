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

package com.starrocks.mysql.ssl;

import com.starrocks.common.Config;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Key;
import java.security.KeyStore;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509KeyManager;
import javax.net.ssl.X509TrustManager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SSLClientAuthTest {
    private static final String PASSWORD = "starrocks";
    private static final String ALICE_SUBJECT = "CN=alice,O=starrocks";

    @TempDir
    static Path dir;

    // a client key and chain signed by the CA in the truststore
    private static KeyStore alice;
    // a self-signed client key that no truststore knows
    private static KeyStore mallory;

    /**
     * Generates with the JDK's keytool a server keystore, a CA with a client certificate it signs, a self-signed
     * client certificate, and a truststore that holds only the CA.
     */
    @BeforeAll
    public static void generateCertificates() throws Exception {
        keytool("-genkeypair", "-alias", "server", "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=localhost",
                "-startdate", "-1d", "-validity", "2", "-storetype", "PKCS12", "-keystore", path("server"),
                "-storepass", PASSWORD, "-keypass", PASSWORD, "-noprompt");

        keytool("-genkeypair", "-alias", "ca", "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=test CA",
                "-ext", "bc:c", "-startdate", "-1d", "-validity", "2", "-storetype", "PKCS12",
                "-keystore", path("ca"), "-storepass", PASSWORD, "-keypass", PASSWORD, "-noprompt");
        keytool("-genkeypair", "-alias", "alice", "-keyalg", "RSA", "-keysize", "2048",
                "-dname", "CN=alice, O=starrocks", "-storetype", "PKCS12", "-keystore", path("ca"),
                "-storepass", PASSWORD, "-keypass", PASSWORD, "-noprompt");
        keytool("-certreq", "-alias", "alice", "-file", dir.resolve("alice.csr").toString(),
                "-keystore", path("ca"), "-storepass", PASSWORD);
        keytool("-gencert", "-alias", "ca", "-infile", dir.resolve("alice.csr").toString(),
                "-outfile", dir.resolve("alice.crt").toString(), "-rfc", "-startdate", "-1d", "-validity", "2",
                "-ext", "EKU=clientAuth", "-keystore", path("ca"), "-storepass", PASSWORD);
        keytool("-importcert", "-alias", "alice", "-file", dir.resolve("alice.crt").toString(),
                "-keystore", path("ca"), "-storepass", PASSWORD, "-noprompt");

        keytool("-genkeypair", "-alias", "mallory", "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=mallory",
                "-startdate", "-1d", "-validity", "2", "-storetype", "PKCS12", "-keystore", path("mallory"),
                "-storepass", PASSWORD, "-keypass", PASSWORD, "-noprompt");

        KeyStore ca = load("ca");
        KeyStore trustStore = KeyStore.getInstance("PKCS12");
        trustStore.load(null, null);
        trustStore.setCertificateEntry("ca", ca.getCertificate("ca"));
        try (OutputStream out = Files.newOutputStream(dir.resolve("truststore.p12"))) {
            trustStore.store(out, PASSWORD.toCharArray());
        }

        // Only alice's entry: a keystore that also held the CA's key could present the CA as the client.
        alice = singleEntry(ca, "alice");
        mallory = singleEntry(load("mallory"), "mallory");
    }

    @BeforeEach
    public void setUp() throws Exception {
        reset();
        Config.ssl_keystore_location = path("server");
        Config.ssl_keystore_password = PASSWORD;
        Config.ssl_key_password = PASSWORD;
    }

    @AfterEach
    public void tearDown() throws Exception {
        reset();
    }

    private static void reset() throws Exception {
        Config.ssl_client_auth = "none";
        Config.ssl_keystore_location = "";
        Config.ssl_keystore_password = "";
        Config.ssl_key_password = "";
        Config.ssl_truststore_location = "";
        Config.ssl_truststore_password = "";
        for (String field : List.of("sslContext", "filteredCiphers", "keyExchange")) {
            setStatic(field, null);
        }
        setStatic("clientAuth", SSLContextLoader.ClientAuth.NONE);
    }

    @Test
    public void testDefaultDoesNotAskForACertificate() throws Exception {
        SSLContextLoader.load();
        SSLEngine server = SSLContextLoader.newServerEngine();
        assertFalse(server.getNeedClientAuth());
        assertFalse(server.getWantClientAuth());

        assertNull(handshake(client(null), SSLContextLoader.newServerEngine()).getPeerCertificate());
        // A client that has a certificate is not asked for it, so it does not send it.
        assertNull(handshake(client(alice), SSLContextLoader.newServerEngine()).getPeerCertificate());
    }

    @Test
    public void testWantAcceptsClientsWithoutACertificate() throws Exception {
        useClientAuth("want");
        assertTrue(SSLContextLoader.newServerEngine().getWantClientAuth());

        assertNull(handshake(client(null), SSLContextLoader.newServerEngine()).getPeerCertificate());
        assertEquals(ALICE_SUBJECT, subject(handshake(client(alice), SSLContextLoader.newServerEngine())));
        assertThrows(SSLException.class, () -> handshake(client(mallory), SSLContextLoader.newServerEngine()));
    }

    @Test
    public void testNeedRefusesClientsWithoutATrustedCertificate() throws Exception {
        useClientAuth("need");
        assertTrue(SSLContextLoader.newServerEngine().getNeedClientAuth());

        assertThrows(SSLException.class, () -> handshake(client(null), SSLContextLoader.newServerEngine()));
        assertThrows(SSLException.class, () -> handshake(client(mallory), SSLContextLoader.newServerEngine()));
        assertEquals(ALICE_SUBJECT, subject(handshake(client(alice), SSLContextLoader.newServerEngine())));
    }

    @Test
    public void testNeedOnTls12() throws Exception {
        useClientAuth("need");
        SSLEngine client = client(alice);
        client.setEnabledProtocols(new String[] {"TLSv1.2"});
        assertEquals(ALICE_SUBJECT, subject(handshake(client, SSLContextLoader.newServerEngine())));

        SSLEngine anonymous = client(null);
        anonymous.setEnabledProtocols(new String[] {"TLSv1.2"});
        assertThrows(SSLException.class, () -> handshake(anonymous, SSLContextLoader.newServerEngine()));
    }

    @Test
    public void testValueIsCaseInsensitive() throws Exception {
        useClientAuth(" NEED ");
        assertTrue(SSLContextLoader.newServerEngine().getNeedClientAuth());
    }

    @Test
    public void testStartupFailsOnAnUnknownValue() {
        Config.ssl_client_auth = "required";
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, SSLContextLoader::load);
        assertTrue(e.getMessage().contains("ssl_client_auth"), e.getMessage());

        // checked even when the MySQL port does not serve TLS
        Config.ssl_keystore_location = "";
        assertThrows(IllegalArgumentException.class, SSLContextLoader::load);
    }

    @Test
    public void testStartupFailsWithoutATruststore() {
        for (String mode : List.of("want", "need")) {
            Config.ssl_client_auth = mode;
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, SSLContextLoader::load);
            assertTrue(e.getMessage().contains("ssl_truststore_location"), e.getMessage());
        }
    }

    @Test
    public void testStartupFailsWithoutAKeystore() {
        Config.ssl_keystore_location = "";
        Config.ssl_client_auth = "need";
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, SSLContextLoader::load);
        assertTrue(e.getMessage().contains("ssl_keystore_location"), e.getMessage());
    }

    // ---------------------------------------------------------------- helpers

    private static void useClientAuth(String mode) throws Exception {
        Config.ssl_client_auth = mode;
        Config.ssl_truststore_location = dir.resolve("truststore.p12").toString();
        Config.ssl_truststore_password = PASSWORD;
        SSLContextLoader.load();
    }

    private static String subject(SSLChannel channel) {
        X509Certificate certificate = channel.getPeerCertificate();
        return certificate == null ? null : certificate.getSubjectX500Principal().getName();
    }

    /**
     * A JDK client that trusts any server and presents the only key in keyStore, or no certificate when it is null.
     */
    private static SSLEngine client(KeyStore keyStore) throws Exception {
        KeyManager[] keyManagers = null;
        if (keyStore != null) {
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keyStore, PASSWORD.toCharArray());
            keyManagers = new KeyManager[] {
                    new AlwaysPresent((X509KeyManager) kmf.getKeyManagers()[0], keyStore.aliases().nextElement())};
        }
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keyManagers, new TrustManager[] {new TrustAll()}, null);
        SSLEngine engine = context.createSSLEngine("localhost", 9030);
        engine.setUseClientMode(true);
        return engine;
    }

    /**
     * Runs a handshake between two engines in memory, the server set up as SSLChannelImp#init does, and returns the
     * server side as a channel. Throws when either side fails the handshake.
     */
    private static SSLChannel handshake(SSLEngine client, SSLEngine server) throws Exception {
        server.setUseClientMode(false);
        ByteBuffer toServer = ByteBuffer.allocate(1 << 17);
        ByteBuffer toClient = ByteBuffer.allocate(1 << 17);
        client.beginHandshake();
        server.beginHandshake();
        boolean clientDone = false;
        boolean serverDone = false;
        for (int i = 0; i < 100 && !(clientDone && serverDone); i++) {
            clientDone |= pump(client, toServer, toClient);
            serverDone |= pump(server, toClient, toServer);
        }
        assertTrue(clientDone && serverDone, "handshake neither finished nor failed");
        return new SSLChannelImp(server, null);
    }

    /**
     * Drives one engine until it waits for its peer: wraps into out, unwraps from in.
     * Returns whether the engine reported the end of its handshake.
     */
    private static boolean pump(SSLEngine engine, ByteBuffer out, ByteBuffer in) throws SSLException {
        ByteBuffer empty = ByteBuffer.allocate(0);
        ByteBuffer app = ByteBuffer.allocate(1 << 17);
        boolean finished = false;
        for (int i = 0; i < 50; i++) {
            SSLEngineResult result;
            switch (engine.getHandshakeStatus()) {
                case NEED_TASK:
                    Runnable task;
                    while ((task = engine.getDelegatedTask()) != null) {
                        task.run();
                    }
                    continue;
                case NEED_WRAP:
                    result = engine.wrap(empty, out);
                    break;
                case NEED_UNWRAP:
                case NEED_UNWRAP_AGAIN:
                    in.flip();
                    result = engine.unwrap(in, app);
                    in.compact();
                    if (result.getStatus() == SSLEngineResult.Status.BUFFER_UNDERFLOW) {
                        return finished;
                    }
                    break;
                default:
                    return finished;
            }
            if (result.getStatus() == SSLEngineResult.Status.CLOSED) {
                throw new SSLException("engine closed during the handshake");
            }
            if (result.getHandshakeStatus() == SSLEngineResult.HandshakeStatus.FINISHED) {
                finished = true;
            }
        }
        return finished;
    }

    private static KeyStore singleEntry(KeyStore source, String alias) throws Exception {
        Key key = source.getKey(alias, PASSWORD.toCharArray());
        Certificate[] chain = source.getCertificateChain(alias);
        KeyStore store = KeyStore.getInstance("PKCS12");
        store.load(null, null);
        store.setKeyEntry(alias, key, PASSWORD.toCharArray(), chain);
        return store;
    }

    private static KeyStore load(String name) throws Exception {
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(dir.resolve(name + ".p12"))) {
            store.load(in, PASSWORD.toCharArray());
        }
        return store;
    }

    private static String path(String name) {
        return dir.resolve(name + ".p12").toString();
    }

    private static void keytool(String... args) throws Exception {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, process.waitFor(), "keytool failed: " + output);
    }

    private static void setStatic(String name, Object value) throws Exception {
        Field field = SSLContextLoader.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(null, value);
    }

    /**
     * Presents its one key whatever CAs the server names. The JDK's own key manager skips a key that none of those
     * CAs issued, which would turn "an untrusted certificate" into "no certificate".
     */
    private static final class AlwaysPresent extends X509ExtendedKeyManager {
        private final X509KeyManager delegate;
        private final String alias;

        AlwaysPresent(X509KeyManager delegate, String alias) {
            this.delegate = delegate;
            this.alias = alias;
        }

        @Override
        public String chooseEngineClientAlias(String[] keyType, Principal[] issuers, SSLEngine engine) {
            return alias;
        }

        @Override
        public String chooseClientAlias(String[] keyType, Principal[] issuers, Socket socket) {
            return alias;
        }

        @Override
        public String[] getClientAliases(String keyType, Principal[] issuers) {
            return new String[] {alias};
        }

        @Override
        public String[] getServerAliases(String keyType, Principal[] issuers) {
            return null;
        }

        @Override
        public String chooseServerAlias(String keyType, Principal[] issuers, Socket socket) {
            return null;
        }

        @Override
        public X509Certificate[] getCertificateChain(String alias) {
            return delegate.getCertificateChain(alias);
        }

        @Override
        public PrivateKey getPrivateKey(String alias) {
            return delegate.getPrivateKey(alias);
        }
    }

    private static final class TrustAll implements X509TrustManager {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }
}
