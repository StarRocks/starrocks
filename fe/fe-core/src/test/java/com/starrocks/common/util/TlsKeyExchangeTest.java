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

package com.starrocks.common.util;

import com.starrocks.common.Config;
import com.starrocks.http.rest.HttpSSLContextLoader;
import com.starrocks.mysql.ssl.SSLContextLoader;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.handler.ssl.DelegatingSslContext;
import io.netty.handler.ssl.SslContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.AlgorithmConstraints;
import java.security.AlgorithmParameters;
import java.security.CryptoPrimitive;
import java.security.Key;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import java.security.interfaces.ECPublicKey;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class TlsKeyExchangeTest {
    private static final String PASSWORD = "starrocks";
    // the alias of each generated keystore entry, also the file name of its keystore
    private static final String RSA_KEYSTORE = "rsa3072";
    private static final String EC_P256_KEYSTORE = "ec256";
    private static final String EC_P384_KEYSTORE = "ec384";

    @TempDir
    static Path keyStoreDir;

    /**
     * Generates the server keystores of the tests with the keytool of the running JDK: a self-signed certificate
     * with an RSA-3072, EC P-256 or EC P-384 key, each in its own PKCS12 file.
     */
    @BeforeAll
    public static void generateKeyStores() throws Exception {
        writeKeyStore(RSA_KEYSTORE, "-keyalg", "RSA", "-keysize", "3072", "-sigalg", "SHA384withRSA");
        writeKeyStore(EC_P256_KEYSTORE, "-keyalg", "EC", "-groupname", "secp256r1", "-sigalg", "SHA256withECDSA");
        writeKeyStore(EC_P384_KEYSTORE, "-keyalg", "EC", "-groupname", "secp384r1", "-sigalg", "SHA384withECDSA");
    }

    private static void writeKeyStore(String alias, String... keyOptions) throws Exception {
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), "-genkeypair",
                "-alias", alias, "-dname", "CN=localhost, O=starrocks", "-startdate", "-1d", "-validity", "2",
                "-storetype", "PKCS12", "-keystore", keyStorePath(alias).toString(),
                "-storepass", PASSWORD, "-keypass", PASSWORD, "-noprompt"));
        command.addAll(List.of(keyOptions));
        Process keytool = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
    }

    @BeforeEach
    public void setUp() throws Exception {
        resetTlsState();
    }

    @AfterEach
    public void tearDown() throws Exception {
        resetTlsState();
    }

    private static void resetTlsState() throws Exception {
        Config.ssl_named_groups = "";
        Config.ssl_keystore_location = "";
        Config.ssl_keystore_password = "";
        Config.ssl_key_password = "";
        Config.ssl_keystore_type = "";
        Config.ssl_keystore_provider = "";
        Config.ssl_truststore_location = "";
        Config.ssl_truststore_password = "";
        Config.enable_https = false;
        for (String field : List.of("sslContext", "filteredCiphers", "keyExchange")) {
            setStatic(SSLContextLoader.class, field, null);
        }
        setStatic(HttpSSLContextLoader.class, "sslContext", null);
        setStatic(HttpSSLContextLoader.class, "initialized", false);
    }

    private static void setStatic(Class<?> clazz, String name, Object value) throws Exception {
        Field field = clazz.getDeclaredField(name);
        field.setAccessible(true);
        field.set(null, value);
    }

    // ---------------------------------------------------------------- parsing

    @Test
    public void testDefaultsKeepTheJdkDefaults() {
        assertFalse(TlsKeyExchange.fromConfig().hasNamedGroups());
        assertFalse(TlsKeyExchange.parse(" , ").hasNamedGroups());
    }

    @Test
    public void testGroupNamesAreCanonicalAndDeduplicated() {
        TlsKeyExchange.Settings settings = TlsKeyExchange.parse(" SECP384R1, X25519 ,secp384r1,, secp521r1");
        assertEquals(List.of("secp384r1", "x25519", "secp521r1"), settings.getNamedGroups());
    }

    @Test
    public void testUnknownGroupsAreRejected() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> TlsKeyExchange.parse("secp384r1,secp384"));
        assertTrue(e.getMessage().contains("'secp384'"), e.getMessage());
        assertTrue(e.getMessage().contains("not enabled in the JVM"), e.getMessage());
    }

    @Test
    public void testGroupsComeFromTheJvm() {
        // a group that only a later JDK enables, such as a hybrid post-quantum group
        List<String> laterJdk = List.of("X25519MLKEM768", "x25519", "secp256r1", "secp384r1", "ffdhe2048");
        TlsKeyExchange.Settings hybrid = TlsKeyExchange.parse("x25519mlkem768, secp384r1", laterJdk);
        assertEquals(List.of("X25519MLKEM768", "secp384r1"), hybrid.getNamedGroups());
        assertEquals(Set.of("x25519", "secp256r1", "ffdhe2048"), hybrid.getRefusedGroups());
        assertTrue(TlsKeyExchange.parse("secp384r1", laterJdk).getRefusedGroups().contains("X25519MLKEM768"));

        // the same list on a JDK that does not enable the group
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> TlsKeyExchange.parse("x25519mlkem768,secp384r1", List.of("x25519", "secp384r1", "ffdhe2048")));
        assertTrue(e.getMessage().contains("'x25519mlkem768'"), e.getMessage());
        assertTrue(e.getMessage().contains("Groups that can be listed: x25519, secp384r1."), e.getMessage());

        List<String> enabled = TlsKeyExchange.enabledGroups();
        assertTrue(enabled.containsAll(List.of("x25519", "secp256r1", "secp384r1", "secp521r1", "ffdhe2048")),
                enabled.toString());
    }

    @Test
    public void testJdk17GroupsFollowTheJvmOption() {
        List<String> defaults = TlsKeyExchange.jdk17Groups(null);
        assertEquals(List.of("x25519", "secp256r1", "secp384r1", "secp521r1", "x448",
                "ffdhe2048", "ffdhe3072", "ffdhe4096", "ffdhe6144", "ffdhe8192"), defaults);
        // SunJSSE strips the quotes and ignores the names it does not support
        assertEquals(List.of("secp384r1", "secp521r1"),
                TlsKeyExchange.jdk17Groups("\"SECP384R1, secp521r1, secp256k1\""));
        assertEquals(defaults, TlsKeyExchange.jdk17Groups("secp256k1"));
    }

    @Test
    public void testFfdheGroupsAreRejected() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> TlsKeyExchange.parse("secp384r1,FFDHE3072"));
        assertTrue(e.getMessage().contains("finite field group ffdhe3072"), e.getMessage());
    }

    // ---------------------------------------------------------------- server certificate

    @Test
    public void testServerCertificateCurveMustBeListed() throws Exception {
        TlsKeyExchange.Settings p384Only = TlsKeyExchange.parse("secp384r1,secp521r1");

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> TlsKeyExchange.checkServerCertificates(loadKeyStore(EC_P256_KEYSTORE), p384Only));
        assertTrue(e.getMessage().contains("secp256r1"), e.getMessage());

        TlsKeyExchange.checkServerCertificates(loadKeyStore(EC_P384_KEYSTORE), p384Only);
        TlsKeyExchange.checkServerCertificates(loadKeyStore(RSA_KEYSTORE), p384Only);
        TlsKeyExchange.checkServerCertificates(loadKeyStore(EC_P256_KEYSTORE), TlsKeyExchange.parse(""));

        ECPublicKey p384Key = (ECPublicKey) loadKeyStore(EC_P384_KEYSTORE).getCertificate(EC_P384_KEYSTORE)
                .getPublicKey();
        assertTrue(TlsKeyExchange.isOnListedCurve(p384Key, List.of("x25519", "secp384r1")));
        // groups that are no EC curve never match
        assertFalse(TlsKeyExchange.isOnListedCurve(p384Key, List.of("x25519", "X25519MLKEM768", "secp256r1")));
    }

    @Test
    public void testStartupFailsOnABadSetting() throws Exception {
        // checked even without a keystore
        Config.ssl_named_groups = "secp384";
        assertThrows(IllegalArgumentException.class, SSLContextLoader::load);

        configureKeystore(EC_P256_KEYSTORE, "secp384r1,secp521r1");
        assertThrows(IllegalArgumentException.class, SSLContextLoader::load);

        Config.enable_https = true;
        assertThrows(IllegalArgumentException.class, HttpSSLContextLoader::getSslContext);
    }

    @Test
    public void testConstraintsRefuseUnlistedGroupsAndEveryDhKey() throws Exception {
        TlsKeyExchange.Settings settings = TlsKeyExchange.parse("secp384r1",
                List.of("X25519MLKEM768", "x25519", "secp384r1", "ffdhe3072"));
        TlsKeyExchange.NamedGroupConstraints constraints =
                new TlsKeyExchange.NamedGroupConstraints(settings.getRefusedGroups(), null);
        Set<CryptoPrimitive> keyAgreement = EnumSet.of(CryptoPrimitive.KEY_AGREEMENT);
        assertTrue(constraints.permits(keyAgreement, "secp384r1", null));
        assertFalse(constraints.permits(keyAgreement, "x25519", null));
        assertFalse(constraints.permits(keyAgreement, "ffdhe3072", null));
        assertFalse(constraints.permits(keyAgreement, "x25519mlkem768", null));
        // SunJSSE also asks about names that are no group, such as cipher suites; the engine's own constraints decide
        assertTrue(constraints.permits(keyAgreement, "TLS_AES_256_GCM_SHA384", null));
        assertTrue(constraints.permits(keyAgreement, "EC", null));

        // a DH key such as the TLS 1.2 DHE fallback uses: the JDK's own 2048-bit DH parameters
        KeyPairGenerator generator = KeyPairGenerator.getInstance("DH");
        generator.initialize(2048);
        Key dhKey = generator.generateKeyPair().getPublic();
        assertFalse(constraints.permits(keyAgreement, dhKey));
        assertFalse(constraints.permits(keyAgreement, "DH", dhKey, null));
        // only key agreement is limited
        assertTrue(constraints.permits(EnumSet.of(CryptoPrimitive.SIGNATURE), dhKey));
        assertTrue(constraints.permits(keyAgreement,
                loadKeyStore(EC_P384_KEYSTORE).getCertificate(EC_P384_KEYSTORE).getPublicKey()));
    }

    // ---------------------------------------------------------------- MySQL port

    @Test
    public void testMysqlDefaultsAreUnchanged() throws Exception {
        configureKeystore(RSA_KEYSTORE, "");
        SSLContextLoader.load();
        SSLEngine server = SSLContextLoader.newServerEngine();
        assertFalse(server.getSSLParameters().getAlgorithmConstraints() instanceof TlsKeyExchange.NamedGroupConstraints);

        assertTrue(handshake(client("x25519"), SSLContextLoader.newServerEngine()));
        assertTrue(handshake(client("secp256r1"), SSLContextLoader.newServerEngine()));
        assertTrue(handshake(tls12Client("x25519"), SSLContextLoader.newServerEngine()));
        // DHE: the client offers no elliptic curve
        assertTrue(handshake(tls12Client("ffdhe2048"), SSLContextLoader.newServerEngine()));
    }

    @Test
    public void testMysqlRemovesWeakCurves() throws Exception {
        configureKeystore(RSA_KEYSTORE, "secp384r1,secp521r1");
        SSLContextLoader.load();

        assertTrue(handshake(client("secp384r1"), SSLContextLoader.newServerEngine()));
        assertTrue(handshake(client("secp521r1"), SSLContextLoader.newServerEngine()));
        assertFalse(handshake(client("secp256r1"), SSLContextLoader.newServerEngine()));
        assertFalse(handshake(client("x25519"), SSLContextLoader.newServerEngine()));
        // no fall back to TLS 1.2 DHE for a client that offers none of the listed groups
        assertFalse(handshake(tls12Client("x25519"), SSLContextLoader.newServerEngine()));
        assertTrue(handshake(tls12Client("secp384r1"), SSLContextLoader.newServerEngine()));
    }

    @Test
    public void testMysqlRefusesDhe() throws Exception {
        configureKeystore(RSA_KEYSTORE, "secp384r1");
        SSLContextLoader.load();

        // SunJSSE answers a DHE client that offers no allowed group with DH parameters of its own
        assertFalse(handshake(tls12Client("ffdhe2048"), SSLContextLoader.newServerEngine()));
        assertFalse(handshake(tls12Client("ffdhe4096"), SSLContextLoader.newServerEngine()));
        assertTrue(handshake(tls12Client("secp384r1"), SSLContextLoader.newServerEngine()));
    }

    @Test
    public void testMysqlHybridGroupOnAJvmThatEnablesIt() throws Exception {
        assumeTrue(TlsKeyExchange.enabledGroups().contains("X25519MLKEM768"), "the JVM does not enable X25519MLKEM768");
        configureKeystore(RSA_KEYSTORE, "X25519MLKEM768");
        SSLContextLoader.load();

        assertTrue(handshake(client("X25519MLKEM768"), SSLContextLoader.newServerEngine()));
        assertFalse(handshake(client("x25519"), SSLContextLoader.newServerEngine()));
        assertFalse(handshake(tls12Client("x25519"), SSLContextLoader.newServerEngine()));
        assertFalse(handshake(tls12Client("ffdhe2048"), SSLContextLoader.newServerEngine()));

        configureKeystore(RSA_KEYSTORE, "X25519MLKEM768,secp384r1");
        SSLContextLoader.load();
        assertTrue(handshake(client("X25519MLKEM768"), SSLContextLoader.newServerEngine()));
        assertTrue(handshake(client("secp384r1"), SSLContextLoader.newServerEngine()));
        assertFalse(handshake(client("x25519"), SSLContextLoader.newServerEngine()));

        // an unlisted group that the JVM enables is refused like any other
        configureKeystore(RSA_KEYSTORE, "secp384r1");
        SSLContextLoader.load();
        assertFalse(handshake(client("X25519MLKEM768"), SSLContextLoader.newServerEngine()));
        assertTrue(handshake(client("secp384r1"), SSLContextLoader.newServerEngine()));
    }

    // ---------------------------------------------------------------- HTTPS port

    @Test
    public void testHttpsRemovesWeakCurves() throws Exception {
        configureKeystore(RSA_KEYSTORE, "secp384r1");
        Config.enable_https = true;

        assertTrue(handshake(client("secp384r1"), httpsServerEngine()));
        assertFalse(handshake(client("x25519"), httpsServerEngine()));
        assertFalse(handshake(client("secp256r1"), httpsServerEngine()));
    }

    @Test
    public void testHttpsRefusesDhe() throws Exception {
        configureKeystore(RSA_KEYSTORE, "secp384r1");
        Config.enable_https = true;

        assertFalse(handshake(tls12Client("ffdhe2048"), httpsServerEngine()));
        assertTrue(handshake(tls12Client("secp384r1"), httpsServerEngine()));
    }

    @Test
    public void testHttpsDefaultsAreNotWrapped() throws Exception {
        configureKeystore(RSA_KEYSTORE, "");
        Config.enable_https = true;
        SslContext context = HttpSSLContextLoader.getSslContext();
        assertFalse(context instanceof DelegatingSslContext);
        assertSame(context, TlsKeyExchange.wrap(context, TlsKeyExchange.fromConfig()));
        assertTrue(handshake(client("x25519"), httpsServerEngine()));
    }

    // ---------------------------------------------------------------- helpers

    private static SSLEngine httpsServerEngine() throws Exception {
        return HttpSSLContextLoader.getSslContext().newHandler(UnpooledByteBufAllocator.DEFAULT).engine();
    }

    private static void configureKeystore(String keystore, String groups) {
        Config.ssl_keystore_location = keyStorePath(keystore).toString();
        Config.ssl_keystore_password = PASSWORD;
        Config.ssl_key_password = PASSWORD;
        Config.ssl_named_groups = groups;
    }

    private static Path keyStorePath(String alias) {
        return keyStoreDir.resolve(alias + ".p12");
    }

    private static KeyStore loadKeyStore(String alias) throws Exception {
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(keyStorePath(alias))) {
            keyStore.load(in, PASSWORD.toCharArray());
        }
        return keyStore;
    }

    /**
     * A JDK TLS 1.3 client that offers exactly one key exchange group.
     */
    private static SSLEngine client(String group) throws Exception {
        SSLEngine engine = newClientEngine(group);
        engine.setEnabledProtocols(new String[] {"TLSv1.3"});
        return engine;
    }

    /**
     * A JDK TLS 1.2 client that offers exactly one key exchange group, and both ECDHE and DHE cipher suites.
     */
    private static SSLEngine tls12Client(String group) throws Exception {
        SSLEngine engine = newClientEngine(group);
        engine.setEnabledProtocols(new String[] {"TLSv1.2"});
        engine.setEnabledCipherSuites(new String[] {
                "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384", "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
                "TLS_DHE_RSA_WITH_AES_256_GCM_SHA384"});
        return engine;
    }

    private static SSLEngine newClientEngine(String group) throws Exception {
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, new TrustManager[] {new TrustAll()}, null);
        SSLEngine engine = context.createSSLEngine("localhost", 9030);
        engine.setUseClientMode(true);
        SSLParameters parameters = engine.getSSLParameters();
        parameters.setAlgorithmConstraints(new OneGroup(group));
        engine.setSSLParameters(parameters);
        return engine;
    }

    /**
     * Runs a handshake between two engines in memory. Returns false when either side fails it.
     */
    private static boolean handshake(SSLEngine client, SSLEngine server) throws Exception {
        server.setUseClientMode(false);
        ByteBuffer toServer = ByteBuffer.allocate(1 << 17);
        ByteBuffer toClient = ByteBuffer.allocate(1 << 17);
        client.beginHandshake();
        server.beginHandshake();
        boolean clientDone = false;
        boolean serverDone = false;
        try {
            for (int i = 0; i < 100 && !(clientDone && serverDone); i++) {
                clientDone |= pump(client, toServer, toClient);
                serverDone |= pump(server, toClient, toServer);
            }
        } catch (SSLException e) {
            return false;
        }
        assertTrue(clientDone && serverDone, "handshake neither finished nor failed");
        return true;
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

    /**
     * Limits a JDK client to one key exchange group by name, and checks nothing else, so that a handshake fails
     * only where the server refuses it.
     */
    private static final class OneGroup implements AlgorithmConstraints {
        private static final Set<String> GROUPS = TlsKeyExchange.enabledGroups().stream()
                .map(group -> group.toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
        private final String group;

        OneGroup(String group) {
            this.group = group.toLowerCase(Locale.ROOT);
        }

        @Override
        public boolean permits(Set<CryptoPrimitive> primitives, String algorithm, AlgorithmParameters parameters) {
            if (algorithm == null || !primitives.contains(CryptoPrimitive.KEY_AGREEMENT)) {
                return true;
            }
            String name = algorithm.toLowerCase(Locale.ROOT);
            return !GROUPS.contains(name) || name.equals(group);
        }

        @Override
        public boolean permits(Set<CryptoPrimitive> primitives, Key key) {
            return true;
        }

        @Override
        public boolean permits(Set<CryptoPrimitive> primitives, String algorithm, Key key,
                               AlgorithmParameters parameters) {
            return true;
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
