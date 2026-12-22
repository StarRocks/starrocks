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

import com.google.common.base.Strings;
import com.starrocks.common.Config;
import com.starrocks.common.util.SSLUtil;
import com.starrocks.common.util.TlsKeyExchange;
import com.starrocks.http.SslUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.Locale;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

public class SSLContextLoader {
    private static final Logger LOG = LogManager.getLogger(SSLContextLoader.class);

    private static SSLContext sslContext;
    private static volatile String[] filteredCiphers;
    // ssl_named_groups as checked by the last createSSLContext
    private static volatile TlsKeyExchange.Settings keyExchange;
    // ssl_client_auth as checked by the last createSSLContext
    private static volatile ClientAuth clientAuth = ClientAuth.NONE;

    /**
     * Whether the MySQL port asks TLS clients for a certificate ({@link Config#ssl_client_auth}).
     */
    public enum ClientAuth {
        NONE,
        WANT,
        NEED;

        public static ClientAuth fromConfig() {
            String value = Strings.nullToEmpty(Config.ssl_client_auth).trim();
            try {
                return value.isEmpty() ? NONE : valueOf(value.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Invalid ssl_client_auth '" + Config.ssl_client_auth
                        + "': expected none, want or need");
            }
        }

        void applyTo(SSLParameters parameters) {
            if (this == NEED) {
                parameters.setNeedClientAuth(true);
            } else if (this == WANT) {
                parameters.setWantClientAuth(true);
            }
        }
    }

    public static void load() throws Exception {
        // Checked even without a keystore, so that a wrong value stops the FE at startup.
        TlsKeyExchange.fromConfig();
        ClientAuth mode = ClientAuth.fromConfig();
        if (!Strings.isNullOrEmpty(Config.ssl_keystore_location)) {
            sslContext = createSSLContext(mode);
            filteredCiphers = filterCiphers(sslContext);
        } else if (mode != ClientAuth.NONE) {
            throw new IllegalArgumentException("ssl_client_auth=" + mode.name().toLowerCase(Locale.ROOT)
                    + " requires ssl_keystore_location: the MySQL port does not serve TLS without it");
        }
    }

    public static SSLContext getSslContext() {
        return sslContext;
    }

    public static SSLEngine newServerEngine() {
        SSLContext context = sslContext;
        TlsKeyExchange.Settings settings = keyExchange;
        SSLEngine engine = context.createSSLEngine();
        SSLParameters parameters = context.getSupportedSSLParameters();
        parameters.setCipherSuites(filteredCiphers);
        clientAuth.applyTo(parameters);
        engine.setSSLParameters(parameters);
        TlsKeyExchange.applyTo(engine, settings);
        return engine;
    }

    private static SSLContext createSSLContext(ClientAuth mode) throws Exception {
        TlsKeyExchange.Settings settings = TlsKeyExchange.fromConfig();
        // Without a truststore the context would trust the JDK's default CAs, so any public certificate would do.
        if (mode != ClientAuth.NONE && Strings.isNullOrEmpty(Config.ssl_truststore_location)) {
            throw new IllegalArgumentException("ssl_client_auth=" + mode.name().toLowerCase(Locale.ROOT)
                    + " requires ssl_truststore_location with the CAs that sign client certificates");
        }
        SSLUtil.registerSecurityProviderIfNeeded(SSLContextLoader.class);

        KeyStore keyStore = SSLUtil.loadKeyStore(Config.ssl_keystore_location, Config.ssl_keystore_password,
                Config.ssl_keystore_type, Config.ssl_keystore_provider, "keystore");
        TlsKeyExchange.checkServerCertificates(keyStore, settings);
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, Config.ssl_key_password.toCharArray());

        SSLContext sslContext = SSLContext.getInstance("TLSv1.2");
        TrustManager[] trustManagers = null;
        if (!Strings.isNullOrEmpty(Config.ssl_truststore_location)) {
            trustManagers = createTrustManagers(Config.ssl_truststore_location, Config.ssl_truststore_password,
                    Config.ssl_truststore_type, Config.ssl_truststore_provider);
        }
        sslContext.init(kmf.getKeyManagers(), trustManagers, new SecureRandom());
        keyExchange = settings;
        clientAuth = mode;
        LOG.info("TLS key exchange of the MySQL port: {}", settings);
        LOG.info("TLS client certificates of the MySQL port: {}", mode.name().toLowerCase(Locale.ROOT));

        return sslContext;
    }

    private static String[] filterCiphers(SSLContext context) {
        String[] supportedCiphers = context.getSupportedSSLParameters().getCipherSuites();
        return SslUtil.filterCipherSuites(supportedCiphers);
    }

    private static TrustManager[] createTrustManagers(String filepath, String keystorePassword,
                                                      String storeType, String storeProvider) throws Exception {
        KeyStore trustStore = SSLUtil.loadKeyStore(filepath, keystorePassword, storeType, storeProvider, "truststore");
        TrustManagerFactory trustFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustFactory.init(trustStore);
        return trustFactory.getTrustManagers();
    }
}
