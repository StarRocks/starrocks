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

package com.starrocks.authentication;

import com.starrocks.authentication.LDAPGroupProvider.LdapAuth;
import com.starrocks.sql.analyzer.SemanticException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.Map;
import javax.naming.Context;

/**
 * Covers the {@code ldap_auth} property: validation, default and the JNDI environment per bind mode.
 */
class LDAPGroupProviderAuthModeTest {

    private static Map<String, String> baseProps() {
        Map<String, String> props = new HashMap<>();
        props.put("type", "ldap");
        props.put(LDAPGroupProvider.LDAP_LDAP_CONN_URL, "ldap://127.0.0.1:389");
        props.put(LDAPGroupProvider.LDAP_PROP_ROOT_DN_KEY, "cn=admin,dc=starrocks,dc=com");
        props.put(LDAPGroupProvider.LDAP_PROP_BASE_DN_KEY, "dc=starrocks,dc=com");
        props.put(LDAPGroupProvider.LDAP_GROUP_FILTER, "(objectClass=groupOfNames)");
        return props;
    }

    private static LDAPGroupProvider provider(Map<String, String> props) {
        return new LDAPGroupProvider("p", props);
    }

    /**
     * Test case: ldap_auth=none without a root password
     * Test point: validation passes and the environment carries no credentials and "none" authentication.
     */
    @Test
    public void testNoneAuthNeedsNoPassword() throws Exception {
        Map<String, String> props = baseProps();
        props.put(LDAPGroupProvider.LDAP_AUTH, "none");
        LDAPGroupProvider provider = provider(props);
        provider.checkProperty();

        Hashtable<String, String> env = provider.buildEnvironment(provider.getLdapBindRootDn(), null, LdapAuth.NONE);
        Assertions.assertEquals("none", env.get(Context.SECURITY_AUTHENTICATION));
        Assertions.assertFalse(env.containsKey(Context.SECURITY_CREDENTIALS));
        Assertions.assertFalse(env.containsKey(Context.SECURITY_PRINCIPAL));
    }

    /**
     * Test case: ldap_auth=simple
     * Test point: the root password is required and the environment carries the credentials.
     */
    @Test
    public void testSimpleAuthRequiresPassword() throws Exception {
        Map<String, String> props = baseProps();
        props.put(LDAPGroupProvider.LDAP_AUTH, "simple");
        Assertions.assertThrows(SemanticException.class, () -> provider(props).checkProperty());

        props.put(LDAPGroupProvider.LDAP_PROP_ROOT_PWD_KEY, "secret");
        LDAPGroupProvider provider = provider(props);
        provider.checkProperty();
        Hashtable<String, String> env = provider.buildEnvironment("cn=admin,dc=starrocks,dc=com", "secret", LdapAuth.SIMPLE);
        Assertions.assertEquals("simple", env.get(Context.SECURITY_AUTHENTICATION));
        Assertions.assertEquals("secret", env.get(Context.SECURITY_CREDENTIALS));
        Assertions.assertEquals("cn=admin,dc=starrocks,dc=com", env.get(Context.SECURITY_PRINCIPAL));
        Assertions.assertThrows(IOException.class,
                () -> provider.buildEnvironment("cn=admin,dc=starrocks,dc=com", "", LdapAuth.SIMPLE));
    }

    /**
     * Test case: ldap_auth omitted, as in providers created before the property existed
     * Test point: it behaves as simple.
     */
    @Test
    public void testOmittedAuthDefaultsToSimple() throws Exception {
        Map<String, String> props = baseProps();
        Assertions.assertThrows(SemanticException.class, () -> provider(props).checkProperty());

        props.put(LDAPGroupProvider.LDAP_PROP_ROOT_PWD_KEY, "secret");
        LDAPGroupProvider provider = provider(props);
        provider.checkProperty();
        Assertions.assertEquals("simple", provider.getLdapAuth());
    }

    /**
     * Test case: an unsupported ldap_auth value
     * Test point: it is rejected with a SemanticException naming the property.
     */
    @Test
    public void testInvalidAuthRejected() {
        Map<String, String> props = baseProps();
        props.put(LDAPGroupProvider.LDAP_AUTH, "kerberos");
        SemanticException e = Assertions.assertThrows(SemanticException.class, () -> provider(props).checkProperty());
        Assertions.assertTrue(e.getMessage().contains(LDAPGroupProvider.LDAP_AUTH));
    }
}
