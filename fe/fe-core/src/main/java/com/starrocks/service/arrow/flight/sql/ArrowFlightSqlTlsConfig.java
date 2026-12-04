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

import com.starrocks.authentication.SslUtils;
import com.starrocks.common.Config;
import io.airlift.security.pem.PemReader;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateNotYetValidException;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.List;
import java.util.Optional;

/**
 * TLS settings of the Arrow Flight SQL server of the FE, taken from the {@code arrow_flight_ssl_*} configs.
 *
 * <p>They secure the FE's own server and the clients the FE opens to other FEs when it forwards requests.
 * The Arrow Flight server of a BE is not covered, so the connections from the FE to a BE stay plaintext.
 *
 * <p>The certificate, key and CA files are read and checked once, when the settings are created, so that a setting
 * that can't work stops the FE from starting instead of failing the handshakes later. The server and every client to
 * another FE use what was read then, until the FE restarts, even if the files are replaced or removed in between.
 */
public final class ArrowFlightSqlTlsConfig {
    // The alias PemReader.loadKeyStore stores the key and its certificate chain under, with an empty password
    private static final String KEY_ALIAS = "key";

    // The paths, for messages and the log
    private final String certFile;
    private final String keyFile;
    // null if arrow_flight_ssl_ca_cert_file is not set
    private final String caCertFile;
    // What was read, as PEM: the certificate chain, the key in PKCS#8, which is the only format gRPC reads, and the CA
    // certificates (null if there are none)
    private final byte[] certPem;
    private final byte[] keyPem;
    private final byte[] caCertPem;
    private final boolean requireClientAuth;

    /**
     * Reads the files and checks that they can be used: the key, unencrypted in PKCS#8 or PKCS#1, belongs to the
     * certificate, the certificate is valid now, and the CA file holds certificates.
     *
     * @throws IllegalArgumentException if a required setting is missing, or a file can't be read or can't be used
     */
    public ArrowFlightSqlTlsConfig(String certFile, String keyFile, String caCertFile, boolean requireClientAuth) {
        this.certFile = checkReadable("arrow_flight_ssl_cert_file", certFile);
        this.keyFile = checkReadable("arrow_flight_ssl_key_file", keyFile);
        try {
            // Also checks that the key matches the certificate
            KeyStore keyStore = PemReader.loadKeyStore(new File(certFile), new File(keyFile), Optional.empty());
            SslUtils.validateCertificates(keyStore);
            // SslUtils checks the certificate of the key. The rest of the chain is sent to the clients too, and they
            // refuse the handshake if one of those certificates is not valid.
            Certificate[] chain = keyStore.getCertificateChain(KEY_ALIAS);
            for (int i = 1; i < chain.length; i++) {
                checkValidity(chain[i]);
            }
            this.certPem = pem("CERTIFICATE", chain);
            this.keyPem = pem("PRIVATE KEY", keyStore.getKey(KEY_ALIAS, new char[0]).getEncoded());
        } catch (IOException | GeneralSecurityException e) {
            throw new IllegalArgumentException("Can't use arrow_flight_ssl_cert_file '" + certFile
                    + "' with arrow_flight_ssl_key_file '" + keyFile + "': " + e.getMessage(), e);
        }

        if (caCertFile == null || caCertFile.isEmpty()) {
            if (requireClientAuth) {
                throw new IllegalArgumentException(
                        "arrow_flight_ssl_ca_cert_file must be set when arrow_flight_ssl_require_client_auth is true");
            }
            this.caCertFile = null;
            this.caCertPem = null;
        } else {
            this.caCertFile = checkReadable("arrow_flight_ssl_ca_cert_file", caCertFile);
            try {
                List<X509Certificate> caCerts = PemReader.readCertificateChain(new File(caCertFile));
                if (caCerts.isEmpty()) {
                    throw new CertificateException("it holds no PEM certificate");
                }
                this.caCertPem = pem("CERTIFICATE", caCerts.toArray(new Certificate[0]));
            } catch (IOException | GeneralSecurityException e) {
                throw new IllegalArgumentException(
                        "Can't use arrow_flight_ssl_ca_cert_file '" + caCertFile + "': " + e.getMessage(), e);
            }
        }
        this.requireClientAuth = requireClientAuth;
    }

    /**
     * @return the settings of the {@code arrow_flight_ssl_*} configs, or null if {@code arrow_flight_ssl_enable} is false
     * @throws IllegalArgumentException if TLS is enabled but the settings are incomplete or a file can't be used
     */
    public static ArrowFlightSqlTlsConfig fromConfig() {
        if (!Config.arrow_flight_ssl_enable) {
            return null;
        }
        return new ArrowFlightSqlTlsConfig(Config.arrow_flight_ssl_cert_file, Config.arrow_flight_ssl_key_file,
                Config.arrow_flight_ssl_ca_cert_file, Config.arrow_flight_ssl_require_client_auth);
    }

    /** The certificate chain of the server, PEM */
    public byte[] getCertPem() {
        return certPem;
    }

    /** The private key of the certificate, PEM in PKCS#8 */
    public byte[] getKeyPem() {
        return keyPem;
    }

    /** The CA certificates to trust, PEM, or null if arrow_flight_ssl_ca_cert_file is not set */
    public byte[] getCaCertPem() {
        return caCertPem;
    }

    public boolean isRequireClientAuth() {
        return requireClientAuth;
    }

    @Override
    public String toString() {
        return "certFile=" + certFile + ", keyFile=" + keyFile + ", caCertFile=" + caCertFile
                + ", requireClientAuth=" + requireClientAuth;
    }

    private static String checkReadable(String config, String path) {
        if (path == null || path.isEmpty()) {
            throw new IllegalArgumentException(config + " must be set when arrow_flight_ssl_enable is true");
        }
        File file = new File(path);
        if (!file.isFile() || !file.canRead()) {
            throw new IllegalArgumentException(config + " '" + path + "' is not a readable file");
        }
        return path;
    }

    private static void checkValidity(Certificate certificate) throws CertificateException {
        if (!(certificate instanceof X509Certificate)) {
            return;
        }
        X509Certificate x509 = (X509Certificate) certificate;
        try {
            x509.checkValidity();
        } catch (CertificateExpiredException e) {
            throw new CertificateExpiredException(
                    "Certificate " + x509.getSubjectX500Principal() + " of the chain is expired: " + e.getMessage());
        } catch (CertificateNotYetValidException e) {
            throw new CertificateNotYetValidException(
                    "Certificate " + x509.getSubjectX500Principal() + " of the chain is not yet valid: " + e.getMessage());
        }
    }

    private static byte[] pem(String type, Certificate[] certificates) throws CertificateException {
        StringBuilder pem = new StringBuilder();
        for (Certificate certificate : certificates) {
            pem.append(new String(pem(type, certificate.getEncoded()), StandardCharsets.US_ASCII));
        }
        return pem.toString().getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] pem(String type, byte[] der) {
        return ("-----BEGIN " + type + "-----\n"
                + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der)
                + "\n-----END " + type + "-----\n").getBytes(StandardCharsets.US_ASCII);
    }
}
