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

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.starrocks.common.Config;
import io.netty.handler.ssl.DelegatingSslContext;
import io.netty.handler.ssl.SslContext;

import java.security.AlgorithmConstraints;
import java.security.AlgorithmParameters;
import java.security.CryptoPrimitive;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.ECParameterSpec;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.crypto.interfaces.DHKey;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;

/**
 * Key exchange groups of the FE TLS listeners (the MySQL port and the HTTPS port), from ssl_named_groups.
 *
 * <p>Without a group list nothing here touches the TLS setup, so the listeners behave as before. A group list can
 * name the groups that the JVM enables, as SSLParameters.getNamedGroups reports them; the JVM option
 * jdk.tls.namedGroups changes that set. The list is applied to every server engine as an AlgorithmConstraints that
 * vetoes key agreement on every enabled group outside the list, and on every finite field DH key, so it can only
 * remove groups. The group list does not set a preference: among the groups both sides accept, the client's
 * order decides.
 *
 * <p>The list cannot name finite field groups. For a TLS 1.2 DHE cipher suite, SunJSSE falls back to DH
 * parameters of its own when the client offers none of the allowed ffdhe groups, without asking by name; this
 * holds for SSLParameters.setNamedGroups on JDK 21 as well. Telling a listed ffdhe group from that fallback
 * would take the RFC 7919 primes, so a group list refuses DHE altogether.
 */
public final class TlsKeyExchange {
    // The finite field DH groups of RFC 7919 are named ffdhe<bits>. A group list refuses them all; see the class
    // comment.
    private static final String FFDHE_PREFIX = "ffdhe";
    // The groups that SunJSSE enables by default on JDK 17 to 19, which have no SSLParameters.getNamedGroups.
    // This list is fixed for those JDK versions; later JDKs report their own.
    private static final List<String> JDK17_DEFAULT_GROUPS = ImmutableList.of(
            "x25519", "secp256r1", "secp384r1", "secp521r1", "x448",
            "ffdhe2048", "ffdhe3072", "ffdhe4096", "ffdhe6144", "ffdhe8192");

    private TlsKeyExchange() {
    }

    /**
     * The checked value of ssl_named_groups.
     */
    public static final class Settings {
        private static final Settings DEFAULTS = new Settings(Collections.emptyList(), Collections.emptySet());

        private final List<String> namedGroups;
        // the enabled groups outside the list
        private final Set<String> refusedGroups;

        private Settings(List<String> namedGroups, Set<String> refusedGroups) {
            this.namedGroups = namedGroups;
            this.refusedGroups = refusedGroups;
        }

        /**
         * The accepted groups as the JVM spells them, or an empty list to keep the JDK defaults.
         */
        public List<String> getNamedGroups() {
            return namedGroups;
        }

        public boolean hasNamedGroups() {
            return !namedGroups.isEmpty();
        }

        Set<String> getRefusedGroups() {
            return refusedGroups;
        }

        @Override
        public String toString() {
            if (namedGroups.isEmpty()) {
                return "named groups=defaults";
            }
            return "named groups=" + String.join(",", namedGroups)
                    + ", refused groups=" + (refusedGroups.isEmpty() ? "none" : String.join(",", refusedGroups));
        }
    }

    /**
     * Reads and checks ssl_named_groups.
     *
     * @throws IllegalArgumentException on a group that the JVM does not enable, or on a finite field DH group
     */
    public static Settings fromConfig() {
        return parse(Config.ssl_named_groups);
    }

    static Settings parse(String namedGroupsValue) {
        List<String> names = splitGroups(namedGroupsValue);
        if (names.isEmpty()) {
            return Settings.DEFAULTS;
        }
        return parse(names, enabledGroups());
    }

    /**
     * Checks the names against the groups the JVM enables, given in the spelling the JVM uses.
     */
    static Settings parse(String namedGroupsValue, List<String> enabledGroups) {
        List<String> names = splitGroups(namedGroupsValue);
        return names.isEmpty() ? Settings.DEFAULTS : parse(names, enabledGroups);
    }

    private static Settings parse(List<String> names, List<String> enabledGroups) {
        Map<String, String> enabled = new LinkedHashMap<>();
        for (String group : enabledGroups) {
            enabled.put(group.toLowerCase(Locale.ROOT), group);
        }
        Set<String> groups = new LinkedHashSet<>();
        for (String name : names) {
            String key = name.toLowerCase(Locale.ROOT);
            if (key.startsWith(FFDHE_PREFIX)) {
                throw new IllegalArgumentException("ssl_named_groups lists the finite field group " + key
                        + ". With a group list set the FE refuses DHE key exchange, so the list cannot include "
                        + "finite field groups.");
            }
            String group = enabled.get(key);
            if (group == null) {
                List<String> listable = new ArrayList<>();
                for (String candidate : enabled.values()) {
                    if (!candidate.toLowerCase(Locale.ROOT).startsWith(FFDHE_PREFIX)) {
                        listable.add(candidate);
                    }
                }
                throw new IllegalArgumentException("The key exchange group '" + name + "' in ssl_named_groups is "
                        + "not enabled in the JVM of the FE. Groups that can be listed: " + String.join(", ", listable)
                        + ". The JVM option -Djdk.tls.namedGroups, when set, limits the enabled groups.");
            }
            groups.add(group);
        }
        Set<String> refused = new LinkedHashSet<>(enabled.values());
        refused.removeAll(groups);
        return new Settings(ImmutableList.copyOf(groups), ImmutableSet.copyOf(refused));
    }

    private static List<String> splitGroups(String value) {
        if (Strings.isNullOrEmpty(value) || value.isBlank()) {
            return Collections.emptyList();
        }
        List<String> names = new ArrayList<>();
        for (String part : value.split(",")) {
            String name = part.trim();
            if (!name.isEmpty()) {
                names.add(name);
            }
        }
        return names;
    }

    /**
     * The key exchange groups that the server engines of the JVM enable. JDK 20 and later report them through
     * SSLParameters.getNamedGroups, which fe-core, built for JDK 17, calls by reflection.
     */
    static List<String> enabledGroups() {
        SSLParameters parameters;
        try {
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(new KeyManager[0], new TrustManager[0], null);
            parameters = context.getDefaultSSLParameters();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot read the TLS key exchange groups of the JVM", e);
        }
        String[] groups;
        try {
            groups = (String[]) SSLParameters.class.getMethod("getNamedGroups").invoke(parameters);
        } catch (NoSuchMethodException e) {
            return jdk17Groups(System.getProperty("jdk.tls.namedGroups")); // JDK 17 to 19
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot read the TLS key exchange groups of the JVM", e);
        }
        if (groups == null) {
            throw new IllegalStateException("The JVM reports no TLS key exchange groups");
        }
        return ImmutableList.copyOf(groups);
    }

    /**
     * The groups that SunJSSE of JDK 17 to 19 enables: its defaults, or those of them that the value of
     * jdk.tls.namedGroups lists. SunJSSE ignores the names in that value that it does not support.
     */
    static List<String> jdk17Groups(String namedGroupsProperty) {
        if (Strings.isNullOrEmpty(namedGroupsProperty)) {
            return JDK17_DEFAULT_GROUPS;
        }
        String value = namedGroupsProperty.trim();
        if (value.length() > 1 && value.startsWith("\"") && value.endsWith("\"")) {
            value = value.substring(1, value.length() - 1);
        }
        Set<String> groups = new LinkedHashSet<>();
        for (String name : splitGroups(value)) {
            for (String group : JDK17_DEFAULT_GROUPS) {
                if (group.equalsIgnoreCase(name)) {
                    groups.add(group);
                }
            }
        }
        return groups.isEmpty() ? JDK17_DEFAULT_GROUPS : ImmutableList.copyOf(groups);
    }

    /**
     * Fails when a server certificate in the keystore has an EC key on a curve that the group list leaves out:
     * SunJSSE then completes no TLS 1.3 handshake with it ("No supported CertificateVerify signature algorithm").
     * RSA certificates are not affected.
     */
    public static void checkServerCertificates(KeyStore keyStore, Settings settings) throws GeneralSecurityException {
        if (!settings.hasNamedGroups()) {
            return;
        }
        for (String alias : Collections.list(keyStore.aliases())) {
            if (!keyStore.isKeyEntry(alias)) {
                continue;
            }
            Certificate certificate = keyStore.getCertificate(alias);
            if (certificate == null || !(certificate.getPublicKey() instanceof ECPublicKey)) {
                continue;
            }
            ECPublicKey key = (ECPublicKey) certificate.getPublicKey();
            if (!isOnListedCurve(key, settings.getNamedGroups())) {
                AlgorithmParameters curve = AlgorithmParameters.getInstance("EC");
                curve.init(key.getParams());
                throw new IllegalArgumentException("The server certificate '" + alias + "' in "
                        + Config.ssl_keystore_location + " has an EC key on curve " + curve
                        + ", which ssl_named_groups does not list. Use an RSA certificate or an EC certificate on "
                        + "a listed curve, or add its curve to ssl_named_groups.");
            }
        }
    }

    /**
     * Whether one of the groups is the elliptic curve of the key. A group that is not an EC curve, such as x25519
     * or a hybrid group, never is.
     */
    static boolean isOnListedCurve(ECPublicKey key, List<String> groups) {
        ECParameterSpec spec = key.getParams();
        for (String group : groups) {
            ECParameterSpec listed;
            try {
                AlgorithmParameters parameters = AlgorithmParameters.getInstance("EC");
                parameters.init(new ECGenParameterSpec(group));
                listed = parameters.getParameterSpec(ECParameterSpec.class);
            } catch (GeneralSecurityException e) {
                continue;
            }
            if (listed.getCurve().equals(spec.getCurve()) && listed.getOrder().equals(spec.getOrder())
                    && listed.getGenerator().equals(spec.getGenerator())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Applies the group list to a server engine. Does nothing when no list is set.
     */
    public static void applyTo(SSLEngine engine, Settings settings) {
        if (!settings.hasNamedGroups()) {
            return;
        }
        SSLParameters parameters = engine.getSSLParameters();
        parameters.setAlgorithmConstraints(
                new NamedGroupConstraints(settings.getRefusedGroups(), parameters.getAlgorithmConstraints()));
        engine.setSSLParameters(parameters);
    }

    /**
     * Wraps a netty server context so that every engine it creates gets the group list. Returns the context
     * itself when no list is set.
     */
    public static SslContext wrap(SslContext context, Settings settings) {
        if (!settings.hasNamedGroups()) {
            return context;
        }
        return new DelegatingSslContext(context) {
            @Override
            protected void initEngine(SSLEngine engine) {
                applyTo(engine, settings);
            }
        };
    }

    /**
     * Vetoes key agreement on the refused groups, and otherwise defers to the constraints the engine already had.
     * SunJSSE asks about a group by its name with KEY_AGREEMENT when it builds the client's supported_groups, picks
     * the server's key share and picks the TLS 1.2 DHE group. It negotiates only the groups it enables, so vetoing
     * every enabled group outside the list leaves the listed ones.
     *
     * <p>For a TLS 1.2 DHE cipher suite, SunJSSE does not ask by name when the client offers no allowed ffdhe
     * group: it falls back to DH parameters of its own (by default the ffdhe2048 prime). It checks the client's
     * DH public key with KEY_AGREEMENT, so vetoing every DH key there makes such a fallback fail the handshake.
     */
    static final class NamedGroupConstraints implements AlgorithmConstraints {
        private final Set<String> refused;
        private final AlgorithmConstraints delegate;

        NamedGroupConstraints(Set<String> refusedGroups, AlgorithmConstraints delegate) {
            ImmutableSet.Builder<String> builder = ImmutableSet.builder();
            for (String group : refusedGroups) {
                builder.add(group.toLowerCase(Locale.ROOT));
            }
            this.refused = builder.build();
            this.delegate = delegate;
        }

        @Override
        public boolean permits(Set<CryptoPrimitive> primitives, String algorithm, AlgorithmParameters parameters) {
            if (algorithm != null && primitives.contains(CryptoPrimitive.KEY_AGREEMENT)
                    && refused.contains(algorithm.toLowerCase(Locale.ROOT))) {
                return false;
            }
            return delegate == null || delegate.permits(primitives, algorithm, parameters);
        }

        @Override
        public boolean permits(Set<CryptoPrimitive> primitives, Key key) {
            return !isDhKeyAgreement(primitives, key) && (delegate == null || delegate.permits(primitives, key));
        }

        @Override
        public boolean permits(Set<CryptoPrimitive> primitives, String algorithm, Key key,
                               AlgorithmParameters parameters) {
            return !isDhKeyAgreement(primitives, key)
                    && (delegate == null || delegate.permits(primitives, algorithm, key, parameters));
        }

        private static boolean isDhKeyAgreement(Set<CryptoPrimitive> primitives, Key key) {
            return key instanceof DHKey && primitives.contains(CryptoPrimitive.KEY_AGREEMENT);
        }
    }
}
