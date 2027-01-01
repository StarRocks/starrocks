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

package com.starrocks.authorization.ranger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;
import com.sun.net.httpserver.HttpsServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.alias.CredentialProvider;
import org.apache.hadoop.security.alias.CredentialProviderFactory;
import org.apache.ranger.audit.destination.SolrAuditDestination;
import org.apache.ranger.audit.model.AuditEventBase;
import org.apache.ranger.audit.model.AuthzAuditEvent;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.impl.HttpClientUtil;
import org.apache.solr.client.solrj.impl.LBHttpSolrClient;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.common.util.NamedList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;

public class JettyFreeSolrAuditDestinationTest {
    private static final String PREFIX = "xasecure.audit.destination.solr";

    private static final String JAAS_PROPERTY = JettyFreeSolrAuditDestination.PROP_JAVA_SECURITY_AUTH_LOGIN_CONFIG;
    private static final String STORE_PASSWORD = "starrocks1";

    private HttpServer solr;
    // The "status" of the update response; null makes the stand-in for Solr answer HTTP 500.
    private volatile Integer updateStatus;
    private SSLContext defaultSslContext;
    private final List<String> requests = new CopyOnWriteArrayList<>();

    @BeforeEach
    public void setUp() throws Exception {
        Assertions.assertNull(System.getProperty(JAAS_PROPERTY));
        defaultSslContext = SSLContext.getDefault();
        // A stand-in for Solr that records each request.
        solr = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        solr.createContext("/", this::answerAsSolr);
        solr.start();
    }

    @AfterEach
    public void tearDown() throws Exception {
        solr.stop(0);
        System.clearProperty(JAAS_PROPERTY);
        HttpClientUtil.resetHttpClientBuilder();
        // Other HTTPS clients of the FE use the JVM's default, so the destination must not change it.
        Assertions.assertSame(defaultSslContext, SSLContext.getDefault());
    }

    private void answerAsSolr(HttpExchange exchange) throws IOException {
        requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
        exchange.getRequestBody().readAllBytes();
        if (updateStatus == null) {
            exchange.sendResponseHeaders(500, -1);
        } else {
            byte[] body = updateResponse(updateStatus);
            exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
        }
        exchange.close();
    }

    private static byte[] updateResponse(int status) throws IOException {
        NamedList<Object> header = new NamedList<>();
        header.add("status", status);
        header.add("QTime", 1);
        NamedList<Object> response = new NamedList<>();
        response.add("responseHeader", header);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        new JavaBinCodec().marshal(response, out);
        return out.toByteArray();
    }

    private static List<AuditEventBase> oneEvent() {
        AuthzAuditEvent event = new AuthzAuditEvent();
        event.setEventId("e1");
        event.setUser("alice");
        return List.of(event);
    }

    private static JettyFreeSolrAuditDestination start(Properties props) {
        JettyFreeSolrAuditDestination dest = new JettyFreeSolrAuditDestination();
        dest.init(props, PREFIX);
        return dest;
    }

    private Properties solrProps() {
        Properties props = new Properties();
        props.setProperty(PREFIX, "true");
        props.setProperty(PREFIX + ".urls", "http://127.0.0.1:" + solr.getAddress().getPort() + "/solr/ranger_audits");
        return props;
    }

    @Test
    public void testFeShipsNoJetty() {
        // The reason this class exists. If Jetty comes back, Ranger's own destination may work
        // again and this class can go.
        Assertions.assertThrows(ClassNotFoundException.class,
                () -> Class.forName("org.eclipse.jetty.client.HttpClient"));
    }

    @Test
    public void testRangerDestinationCannotConnectWithoutJetty() throws Exception {
        SolrAuditDestination ranger = new SolrAuditDestination();
        ranger.init(solrProps(), PREFIX);
        SSLContext.setDefault(defaultSslContext); // Ranger's class replaces it
        Field client = SolrAuditDestination.class.getDeclaredField("solrClient");
        client.setAccessible(true);
        Assertions.assertNull(client.get(ranger));
    }

    @Test
    public void testSendsBatchToSolrWithoutJetty() {
        updateStatus = 0;
        JettyFreeSolrAuditDestination dest = start(solrProps());
        try {
            Assertions.assertInstanceOf(LBHttpSolrClient.class, dest.getSolrClient());
            Assertions.assertTrue(dest.log(oneEvent()));
            Assertions.assertEquals(List.of("POST /solr/ranger_audits/update"), requests);
            Assertions.assertEquals(1, dest.getTotalSuccessCount());
        } finally {
            dest.stop();
        }
        Assertions.assertNull(dest.getSolrClient());
    }

    @Test
    public void testFailedBatchIsReportedAsNotSent() {
        // log() returns false, so the queue in front of the destination keeps the batch.
        JettyFreeSolrAuditDestination dest = start(solrProps());
        try {
            Assertions.assertFalse(dest.log(oneEvent())); // HTTP 500
            Assertions.assertEquals(1, dest.getTotalFailedCount() + dest.getTotalDeferredCount());
            updateStatus = 1; // HTTP 200 with an error status in the response
            Assertions.assertFalse(dest.log(oneEvent()));
            Assertions.assertEquals(2, dest.getTotalFailedCount() + dest.getTotalDeferredCount());
            Assertions.assertEquals(0, dest.getTotalSuccessCount());
        } finally {
            dest.stop();
        }
    }

    @Test
    public void testUsesNextUrlWhenFirstIsDown() {
        // How SolrCloud is configured: the URLs of its nodes, separated by commas.
        updateStatus = 0;
        Properties props = solrProps();
        props.setProperty(PREFIX + ".urls", "http://127.0.0.1:1/solr/ranger_audits," + props.getProperty(PREFIX + ".urls"));
        JettyFreeSolrAuditDestination dest = start(props);
        try {
            Assertions.assertTrue(dest.log(oneEvent()));
            Assertions.assertEquals(List.of("POST /solr/ranger_audits/update"), requests);
        } finally {
            dest.stop();
        }
    }

    @Test
    public void testNoAddressConfigured() {
        Properties props = solrProps();
        props.setProperty(PREFIX + ".urls", "NONE");
        props.setProperty(PREFIX + ".zookeepers", "NONE");
        JettyFreeSolrAuditDestination dest = start(props);
        try {
            Assertions.assertNull(dest.getSolrClient());
            Assertions.assertFalse(dest.log(oneEvent()));
            Assertions.assertEquals(1, dest.getTotalDeferredCount());
        } finally {
            dest.stop();
        }
    }

    @Test
    public void testKerberizedSolrStillNeedsJetty() {
        // Not supported: with a JAAS login config the Kerberos client is still used, as in Ranger.
        // It must fail inside the destination and not reach the caller.
        Properties props = solrProps();
        props.setProperty(PREFIX + ".force.use.inmemory.jaas.config", "true");
        JettyFreeSolrAuditDestination dest = start(props);
        try {
            Assertions.assertEquals("/dev/null", System.getProperty(JAAS_PROPERTY));
            Assertions.assertNull(dest.getSolrClient());
            Assertions.assertFalse(dest.log(oneEvent()));
            Assertions.assertEquals(List.of(), requests);
        } finally {
            dest.stop();
        }
    }

    @Test
    public void testZooKeeperAddressCreatesCloudClient() {
        // Same as Ranger. Sending through it is not supported: the FE does not ship zookeeper-jute.
        Properties props = solrProps();
        props.setProperty(PREFIX + ".zookeepers", "127.0.0.1:1/solr");
        props.setProperty(PREFIX + ".collection", "audits");
        JettyFreeSolrAuditDestination dest = start(props);
        try {
            CloudSolrClient client = Assertions.assertInstanceOf(CloudSolrClient.class, dest.getSolrClient());
            Assertions.assertEquals("audits", client.getDefaultCollection());
        } finally {
            dest.stop();
        }
    }

    @Test
    public void testUnexpectedErrorDoesNotReachTheCaller() {
        JettyFreeSolrAuditDestination dest = start(solrProps());
        try {
            Assertions.assertFalse(dest.log(Collections.singletonList(null)));
            Assertions.assertEquals(1, dest.getTotalDeferredCount());
        } finally {
            dest.stop();
        }
    }

    @Test
    public void testHttpsSolrUsesRangerStores(@TempDir Path dir) throws Exception {
        String keyStore = createKeyStore(dir);
        updateStatus = 0;
        HttpsServer https = startHttpsSolr(keyStore);
        try {
            // Solr requires a client certificate, so this needs both stores.
            Properties props = sslProps(dir, keyStore, STORE_PASSWORD);
            props.setProperty(PREFIX + ".urls", "https://127.0.0.1:" + https.getAddress().getPort() + "/solr/ranger_audits");
            JettyFreeSolrAuditDestination dest = start(props);
            Assertions.assertTrue(dest.log(oneEvent()));
            dest.stop();
            Assertions.assertEquals(List.of("POST /solr/ranger_audits/update"), requests);

            // The stores do not get in the way of a Solr without TLS.
            dest = start(sslProps(dir, keyStore, STORE_PASSWORD));
            Assertions.assertTrue(dest.log(oneEvent()));
            dest.stop();
            Assertions.assertEquals(2, requests.size());
        } finally {
            https.stop(0);
        }
    }

    @Test
    public void testHttpsSolrIsNotTrustedWithoutUsableStores(@TempDir Path dir) throws Exception {
        String keyStore = createKeyStore(dir);
        updateStatus = 0;
        HttpsServer https = startHttpsSolr(keyStore);
        try {
            for (Properties props : List.of(solrProps(),
                    sslProps(dir, keyStore, "wrong-password"),
                    sslProps(dir, dir.resolve("missing.jks").toString(), STORE_PASSWORD))) {
                props.setProperty(PREFIX + ".urls",
                        "https://127.0.0.1:" + https.getAddress().getPort() + "/solr/ranger_audits");
                JettyFreeSolrAuditDestination dest = start(props);
                Assertions.assertFalse(dest.log(oneEvent()));
                dest.stop();
            }
            Assertions.assertEquals(List.of(), requests);
        } finally {
            https.stop(0);
        }
    }

    // A self-signed certificate for 127.0.0.1 that is the key and the trusted certificate of both sides.
    private static String createKeyStore(Path dir) throws Exception {
        String keyStore = dir.resolve("solr.jks").toString();
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
                "-genkeypair", "-alias", "solr", "-keyalg", "RSA", "-dname", "CN=localhost", "-ext", "SAN=ip:127.0.0.1",
                "-storetype", "JKS", "-keystore", keyStore, "-storepass", STORE_PASSWORD, "-keypass", STORE_PASSWORD)
                .redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        Assertions.assertEquals(0, process.waitFor(), output);
        return keyStore;
    }

    private Properties sslProps(Path dir, String keyStore, String password) throws Exception {
        String credentials = "jceks://file" + dir.resolve(System.nanoTime() + ".jceks");
        Configuration conf = new Configuration(false);
        conf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, credentials);
        CredentialProvider provider = CredentialProviderFactory.getProviders(conf).get(0);
        provider.createCredentialEntry("sslKeyStore", password.toCharArray());
        provider.createCredentialEntry("sslTrustStore", password.toCharArray());
        provider.flush();

        Properties props = solrProps();
        props.setProperty("xasecure.policymgr.clientssl.keystore", keyStore);
        props.setProperty("xasecure.policymgr.clientssl.keystore.credential.file", credentials);
        props.setProperty("xasecure.policymgr.clientssl.truststore", keyStore);
        props.setProperty("xasecure.policymgr.clientssl.truststore.credential.file", credentials);
        return props;
    }

    private HttpsServer startHttpsSolr(String keyStore) throws Exception {
        KeyStore store = KeyStore.getInstance(new File(keyStore), STORE_PASSWORD.toCharArray());
        KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(store, STORE_PASSWORD.toCharArray());
        TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(store);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keys.getKeyManagers(), trust.getTrustManagers(), null);

        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(context) {
            @Override
            public void configure(HttpsParameters params) {
                SSLParameters ssl = context.getDefaultSSLParameters();
                ssl.setNeedClientAuth(true);
                params.setSSLParameters(ssl);
            }
        });
        server.createContext("/", this::answerAsSolr);
        server.start();
        return server;
    }
}
