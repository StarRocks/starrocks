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

package com.starrocks.credential;

import com.starrocks.catalog.JDBCResource;
import com.starrocks.common.util.PrintableMap;
import com.starrocks.connector.iceberg.IcebergCatalogProperties;
import com.starrocks.connector.iceberg.rest.OAuth2SecurityConfig;
import com.starrocks.connector.share.credential.CloudConfigurationConstants;
import com.starrocks.connector.uc.UnityCatalogMetastore;
import com.starrocks.credential.azure.AzureStoragePath;
import org.apache.iceberg.aws.AwsProperties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class CredentialUtilTest {
    @Test
    public void testAdls2SecretsAreMaskedInRenderedProperties() {
        for (String key : List.of(CloudConfigurationConstants.AZURE_ADLS2_SHARED_KEY,
                CloudConfigurationConstants.AZURE_ADLS2_SAS_TOKEN,
                CloudConfigurationConstants.AZURE_ADLS2_OAUTH2_CLIENT_SECRET)) {
            for (String secret : List.of("", "abc", "fake-sensitive-credential")) {
                Map<String, String> properties = new HashMap<>(Map.of(key, secret,
                        CloudConfigurationConstants.AZURE_ADLS2_ENDPOINT, "account.dfs.core.windows.net"));
                CredentialUtil.maskCredential(properties);
                String rendered = new PrintableMap<>(properties, " = ", true, true).toString();
                Assertions.assertTrue(rendered.contains("******"), key);
                Assertions.assertTrue(rendered.contains("account.dfs.core.windows.net"));
                if (!secret.isEmpty()) {
                    Assertions.assertFalse(rendered.contains(secret), key);
                }
                // SQL renderers that mask directly through PrintableMap must cover the same credentials.
                rendered = new PrintableMap<>(Map.of(key, secret), " = ", true, true, true).toString();
                Assertions.assertTrue(rendered.contains("***"), key);
                if (!secret.isEmpty()) {
                    Assertions.assertFalse(rendered.contains(secret), key);
                }
            }
        }
    }

    @Test
    public void testMaskCredential() {
        Map<String, String> properties = new HashMap<>();
        String key = CloudConfigurationConstants.AWS_S3_SECRET_KEY;

        properties.put(key, "");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("******", properties.get(key));

        properties.put(key, "he");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("******", properties.get(key));

        properties.put(key, "hehe");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("******", properties.get(key));

        properties.put(key, "heheh");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("he******eh", properties.get(key));

        properties.put(CloudConfigurationConstants.AZURE_PATH_KEY, "path");
        CredentialUtil.maskCredential(properties);
        Assertions.assertFalse(properties.containsKey(CloudConfigurationConstants.AZURE_PATH_KEY));
    }

    @Test
    public void testMaskIcebergRestCatalogCredential() {
        Map<String, String> properties = new HashMap<>();
        String key = IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX +
                OAuth2SecurityConfig.OAUTH2_CREDENTIAL;
        properties.put(key, "7758258");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("77******58", properties.get(key));

        key = IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX +
                OAuth2SecurityConfig.OAUTH2_TOKEN;
        properties.put(key, "1223344565");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("12******65", properties.get(key));

        key = IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX +
                AwsProperties.REST_ACCESS_KEY_ID;
        properties.put(key, "7758258");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("77******58", properties.get(key));

        key = IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX +
                AwsProperties.REST_SECRET_ACCESS_KEY;
        properties.put(key, "7758258");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("77******58", properties.get(key));
    }

    @Test
    public void testMaskJDBCCatalogPassword() {
        Map<String, String> properties = new HashMap<>();
        properties.put(JDBCResource.PASSWORD, "7758258");
        CredentialUtil.maskCredential(properties);
        Assertions.assertFalse(properties.containsKey(JDBCResource.PASSWORD));
    }

    @Test
    public void testMaskHuaweiOBSCredential() {
        Map<String, String> properties = new HashMap<>();

        // Test underscore format
        properties.put(CloudConfigurationConstants.HUAWEI_OBS_ACCESS_KEY, "AKIAIOSFODNN7EXAMPLE");
        properties.put(CloudConfigurationConstants.HUAWEI_OBS_SECRET_KEY, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("AK******LE", properties.get(CloudConfigurationConstants.HUAWEI_OBS_ACCESS_KEY));
        Assertions.assertEquals("wJ******EY", properties.get(CloudConfigurationConstants.HUAWEI_OBS_SECRET_KEY));

        // Test dot format
        properties.clear();
        properties.put(CloudConfigurationConstants.HUAWEI_OBS_ACCESS_KEY_DOT, "AKIAIOSFODNN7EXAMPLE");
        properties.put(CloudConfigurationConstants.HUAWEI_OBS_SECRET_KEY_DOT, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("AK******LE", properties.get(CloudConfigurationConstants.HUAWEI_OBS_ACCESS_KEY_DOT));
        Assertions.assertEquals("wJ******EY", properties.get(CloudConfigurationConstants.HUAWEI_OBS_SECRET_KEY_DOT));
    }

    @Test
    public void testMaskTencentCOSCredential() {
        Map<String, String> properties = new HashMap<>();
        properties.put(CloudConfigurationConstants.TENCENT_COS_ACCESS_KEY, "test_cos_access_key");
        properties.put(CloudConfigurationConstants.TENCENT_COS_SECRET_KEY, "test_cos_secret_key");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("te******ey", properties.get(CloudConfigurationConstants.TENCENT_COS_ACCESS_KEY));
        Assertions.assertEquals("te******ey", properties.get(CloudConfigurationConstants.TENCENT_COS_SECRET_KEY));
    }

    @Test
    public void testMaskIcebergJdbcCatalogPassword() {
        Map<String, String> properties = new HashMap<>();
        properties.put(IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX +
                IcebergCatalogProperties.ICEBERG_JDBC_PASSWORD, "12345678");
        CredentialUtil.maskCredential(properties);
        Assertions.assertEquals("12******78", properties.get(
                IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX +
                        IcebergCatalogProperties.ICEBERG_JDBC_PASSWORD));
    }

    @Test
    public void testMaskUnityCatalogToken() {
        Map<String, String> properties = new HashMap<>();
        properties.put(UnityCatalogMetastore.UC_HOST, "https://unity.example.com");
        properties.put(UnityCatalogMetastore.UC_TOKEN, "fake-unity-token");
        properties.put(UnityCatalogMetastore.UC_CATALOG_NAME, "main");

        Map<String, String> masked = CredentialUtil.maskedCopy(properties);

        Assertions.assertEquals("fa******en", masked.get(UnityCatalogMetastore.UC_TOKEN));
        Assertions.assertEquals("https://unity.example.com", masked.get(UnityCatalogMetastore.UC_HOST));
        Assertions.assertEquals("main", masked.get(UnityCatalogMetastore.UC_CATALOG_NAME));
        Assertions.assertTrue(PrintableMap.isSensitiveKey(UnityCatalogMetastore.UC_TOKEN));
    }

    @Test
    public void testAzurePathParseWithABFS() {
        String uri = "abfs://bottle@smith.dfs.core.windows.net/path/1/2";
        AzureStoragePath path = CredentialUtil.parseAzureStoragePath(uri);
        Assertions.assertEquals(path.getContainer(), "bottle");
        Assertions.assertEquals(path.getStorageAccount(), "smith");

        uri = "abfss://bottle@smith.dfs.core.windows.net/path/1/2";
        path = CredentialUtil.parseAzureStoragePath(uri);
        Assertions.assertEquals("bottle", path.getContainer());
        Assertions.assertEquals("smith", path.getStorageAccount());

        uri = "abfs://a@.dfs.core.windows.net/path/1/2";
        path = CredentialUtil.parseAzureStoragePath(uri);
        Assertions.assertEquals("", path.getContainer());
        Assertions.assertEquals("", path.getStorageAccount());

        uri = "abfs://a@p/path/1/2";
        path = CredentialUtil.parseAzureStoragePath(uri);
        Assertions.assertEquals("", path.getContainer());
        Assertions.assertEquals("", path.getStorageAccount());

        uri = "";
        path = CredentialUtil.parseAzureStoragePath(uri);
        Assertions.assertEquals("", path.getContainer());
        Assertions.assertEquals("", path.getStorageAccount());
    }

    @Test
    public void testAzurePathParseWithWASB() {
        String uri = "wasb://bottle@smith.blob.core.windows.net/path/1/2";
        AzureStoragePath path = CredentialUtil.parseAzureStoragePath(uri);
        Assertions.assertEquals(path.getContainer(), "bottle");
        Assertions.assertEquals(path.getStorageAccount(), "smith");

        uri = "wasbs://bottle@smith.blob.core.windows.net/path/1/2";
        path = CredentialUtil.parseAzureStoragePath(uri);
        Assertions.assertEquals("bottle", path.getContainer());
        Assertions.assertEquals("smith", path.getStorageAccount());

        uri = "wasb://a@.blob.core.windows.net/path/1/2";
        path = CredentialUtil.parseAzureStoragePath(uri);
        Assertions.assertEquals("", path.getContainer());
        Assertions.assertEquals("", path.getStorageAccount());

        uri = "wasb://a@p/path/1/2";
        path = CredentialUtil.parseAzureStoragePath(uri);
        Assertions.assertEquals("", path.getContainer());
        Assertions.assertEquals("", path.getStorageAccount());
    }

    @Test
    public void testMaskedCopyDoesNotMutateSource() {
        String key = IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX + OAuth2SecurityConfig.OAUTH2_TOKEN;
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "iceberg");
        properties.put(key, "supersecrettoken");

        Map<String, String> masked = CredentialUtil.maskedCopy(properties);

        Assertions.assertEquals("su******en", masked.get(key));
        Assertions.assertEquals("iceberg", masked.get("type"));
        // the source map may be live configuration, so it must be left untouched
        Assertions.assertEquals("supersecrettoken", properties.get(key));
    }

    @Test
    public void testMaskCredentialCoversSessionTokensAndSecrets() {
        String prefix = IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX;
        Map<String, String> properties = new HashMap<>();
        for (String key : List.of(CloudConfigurationConstants.AWS_S3_SESSION_TOKEN,
                CloudConfigurationConstants.AWS_GLUE_SESSION_TOKEN,
                CloudConfigurationConstants.AZURE_BLOB_OAUTH2_CLIENT_SECRET,
                CloudConfigurationConstants.AZURE_ADLS2_SAS_TOKEN,
                CloudConfigurationConstants.HDFS_PASSWORD,
                CloudConfigurationConstants.HADOOP_KERBEROS_KEYTAB_CONTENT,
                CloudConfigurationConstants.HDFS_KERBEROS_KEYTAB_CONTENT_DEPRECATED,
                prefix + "s3.access-key-id",
                prefix + "s3.secret-access-key",
                prefix + "s3.session-token",
                prefix + "gcs.oauth2.token",
                prefix + "gcs.client-lib-token",
                prefix + "gcs.encryption-key",
                prefix + "gcs.decryption-key",
                prefix + "adls.auth.shared-key.account.key",
                prefix + "adls.token")) {
            properties.put(key, "supersecretvalue");
        }

        Map<String, String> masked = CredentialUtil.maskedCopy(properties);

        for (Map.Entry<String, String> entry : masked.entrySet()) {
            Assertions.assertEquals("su******ue", entry.getValue(), "expected " + entry.getKey() + " to be masked");
            // SHOW CREATE / AST rendering and the audit redaction read PrintableMap.SENSITIVE_KEY
            Assertions.assertTrue(PrintableMap.SENSITIVE_KEY.contains(entry.getKey()), entry.getKey());
        }
    }

    @Test
    public void testMaskCredentialLeavesNonSecretKeysAlone() {
        // Keytab / token-file keys name a file on disk rather than carrying the credential.
        String prefix = IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX;
        Map<String, String> properties = new HashMap<>();
        properties.put(CloudConfigurationConstants.HADOOP_KERBEROS_KEYTAB, "/etc/security/a.keytab");
        properties.put(CloudConfigurationConstants.AZURE_ADLS2_OAUTH2_TOKEN_FILE, "/var/run/token");
        properties.put(prefix + "uri", "https://rest.example.com/catalog");
        properties.put(prefix + "oauth2.scope", "catalog-scope");

        Map<String, String> masked = CredentialUtil.maskedCopy(properties);

        Assertions.assertEquals(properties, masked);
    }

    @Test
    public void testMaskCredentialRemovesDeprecatedBarePassword() {
        Map<String, String> properties = new HashMap<>();
        properties.put(CloudConfigurationConstants.HDFS_PASSWORD_DEPRECATED, "supersecretvalue");
        properties.put("type", "hive");

        Map<String, String> masked = CredentialUtil.maskedCopy(properties);

        // doMask drops this key outright as JDBCResource.PASSWORD, so it never needs masking.
        Assertions.assertFalse(masked.containsKey(CloudConfigurationConstants.HDFS_PASSWORD_DEPRECATED));
        Assertions.assertEquals("hive", masked.get("type"));
    }

    @Test
    public void testMaskCredentialCoversPrefixedAndPrintableMapOnlyKeys() {
        String sasKey = IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX +
                "adls.sas-token.account.dfs.core.windows.net";
        String sasExpiresKey = IcebergCatalogProperties.ICEBERG_CUSTOM_PROPERTIES_PREFIX +
                "adls.sas-token-expires-at-ms.account.dfs.core.windows.net";
        Map<String, String> properties = new HashMap<>();
        properties.put(sasKey, "supersecretvalue");
        properties.put(sasExpiresKey, "1700000000000");
        // only listed in PrintableMap.SENSITIVE_KEY
        properties.put("fs.s3a.secret.key", "supersecretvalue");
        // keys match case-insensitively, like the audit redaction
        properties.put("AWS.S3.SECRET_KEY", "supersecretvalue");

        Map<String, String> masked = CredentialUtil.maskedCopy(properties);

        Assertions.assertEquals("su******ue", masked.get(sasKey));
        Assertions.assertEquals("su******ue", masked.get("fs.s3a.secret.key"));
        Assertions.assertEquals("su******ue", masked.get("AWS.S3.SECRET_KEY"));
        Assertions.assertEquals("1700000000000", masked.get(sasExpiresKey));
        Assertions.assertTrue(PrintableMap.isSensitiveKey(sasKey));
        Assertions.assertFalse(PrintableMap.isSensitiveKey(sasExpiresKey));
        Assertions.assertTrue(new PrintableMap<>(Map.of(sasKey, "supersecretvalue"), " = ", true, false, true)
                .toString().contains("***"));
    }
}
