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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

<<<<<<< HEAD
=======
import java.util.List;
import java.util.Locale;
import java.util.Map;

>>>>>>> 556e1a47c4e... [Enhancement][RB-3004] Reduce FE CPU cost of SQL credential redaction and vector literal parsing (#74918)
public class SqlCredentialRedactorTest {

    @Test
    public void testRedactAIProviderApiKey() {
        String sql = "CREATE AI PROVIDER p PROPERTIES ('API_KEY'='secret-ai-key')";
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(sql));
        Assertions.assertFalse(SqlCredentialRedactor.redact(sql).contains("secret-ai-key"));
        Assertions.assertFalse(new PrintableMap<>(java.util.Map.of("api_key", "secret-ai-key"),
                "=", true, false, true).toString().contains("secret-ai-key"));
    }

    @Test
    public void testRedactNamedArgumentCredentials() {
        // http_request(password => '...'): a bare identifier followed by "=>"
        String sql = "SELECT http_request(url => 'https://api.example.com/v1', method => 'POST', "
                + "username => 'svc', password => 'SuperSecretPw!', body => '{\"k\": 1}')";
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(sql));
        Assertions.assertEquals("SELECT http_request(url => 'https://api.example.com/v1', method => 'POST', "
                + "username => 'svc', password => '***', body => '{\"k\": 1}')", SqlCredentialRedactor.redact(sql));

        // No spaces, upper case key, double quotes, backquoted key, value spanning lines
        Assertions.assertEquals("f(PASSWORD=>'***')", SqlCredentialRedactor.redact("f(PASSWORD=>'p1')"));
        Assertions.assertEquals("f(password => \"***\")", SqlCredentialRedactor.redact("f(password => \"p1\")"));
        Assertions.assertEquals("f(`password` => '***')", SqlCredentialRedactor.redact("f(`password` => 'p1')"));
        Assertions.assertEquals("f(password\n  =>\n  '***')",
                SqlCredentialRedactor.redact("f(password\n  =>\n  'line1\nline2')"));

        // Quotes inside the literal must not end the value early
        Assertions.assertEquals("f(password => '***', url => 'u')",
                SqlCredentialRedactor.redact("f(password => 'it''s, a => ''secret', url => 'u')"));
        Assertions.assertEquals("f(password => '***', url => 'u')",
                SqlCredentialRedactor.redact("f(password => 'it\\'s secret', url => 'u')"));
        Assertions.assertEquals("f(password => '***', url => 'u')",
                SqlCredentialRedactor.redact("f(password => '', url => 'u')"));

        // Other named arguments and non-literal values are left alone
        String untouched = "SELECT http_request(url => 'https://a.example.com', my_password_hint => 'x', "
                + "password => pw_col) FROM t";
        Assertions.assertEquals(untouched, SqlCredentialRedactor.redact(untouched));

        // A "=>" inside the literal of another argument is not an argument of its own
        Assertions.assertEquals("f(note => 'use password => ''x''', password => '***')",
                SqlCredentialRedactor.redact("f(note => 'use password => ''x''', password => 'p')"));

        // A "=>" or a quote inside a comment, a string literal or a backquoted identifier does not start an
        // argument or a literal, so it cannot hide a later password from this or the other redactions
        Assertions.assertEquals("/* password => ' */ SET PASSWORD = '***'",
                SqlCredentialRedactor.redact("/* password => ' */ SET PASSWORD = 'secret'"));
        Assertions.assertEquals("-- password => '\nSELECT f(password => '***')",
                SqlCredentialRedactor.redact("-- password => '\nSELECT f(password => 'p')"));
        Assertions.assertEquals("SELECT ' password => ''x' AS c, f(password => '***')",
                SqlCredentialRedactor.redact("SELECT ' password => ''x' AS c, f(password => 'p')"));
        Assertions.assertEquals("SELECT ` password => 'x` AS c, f(password => '***')",
                SqlCredentialRedactor.redact("SELECT ` password => 'x` AS c, f(password => 'p')"));

        // Comments between the key, "=>" and the value are ignored, as by the parser
        Assertions.assertEquals("f(password /* c */ => -- d\n '***')",
                SqlCredentialRedactor.redact("f(password /* c */ => -- d\n 'p')"));

        // The body of an inline UDF ($$ ... $$) is one token as well, so a "=>" or a quote in it does not start
        // an argument or a literal
        Assertions.assertEquals("CREATE FUNCTION f(STRING) RETURNS STRING PROPERTIES (\"type\" = \"Python\") AS $$\n"
                        + "# password => '\nq = \"SET PASSWORD = '***'\"\n$$",
                SqlCredentialRedactor.redact("CREATE FUNCTION f(STRING) RETURNS STRING PROPERTIES (\"type\" = \"Python\") "
                        + "AS $$\n# password => '\nq = \"SET PASSWORD = 'secret'\"\n$$"));
        Assertions.assertEquals("SELECT $$ x' $$ AS c, f(password => '***')",
                SqlCredentialRedactor.redact("SELECT $$ x' $$ AS c, f(password => 'p')"));
        // U+3000 is a letter as well as whitespace, so U+3000 followed by "$$" is an identifier, also at the start
        // of a line after a "--" comment
        Assertions.assertEquals("\u3000$$ ' $$ password => ' SET PASSWORD = '***'",
                SqlCredentialRedactor.redact("\u3000$$ ' $$ password => ' SET PASSWORD = 'secret'"));
        Assertions.assertEquals("-- c\n\u3000$$ ' $$ password => ' SET PASSWORD = '***'",
                SqlCredentialRedactor.redact("-- c\n\u3000$$ ' $$ password => ' SET PASSWORD = 'secret'"));
        // A "/*" that is not closed is not a comment
        Assertions.assertEquals("/* f(password => '***')", SqlCredentialRedactor.redact("/* f(password => 'p')"));

        // "key"=value inside the literal of another argument: the key/value redaction also removes the closing quote
        // of that literal, which must not hide the next argument
        Assertions.assertEquals("f(body => '\"password\" = ***, password => '***')",
                SqlCredentialRedactor.redact("f(body => '\"password\"=abc', password => 'secret')"));

        // The quoted key/value form is still redacted next to a named argument
        String mixed = SqlCredentialRedactor.redact("f(password => 'named-secret') /* 'password' = 'kv-secret' */");
        Assertions.assertFalse(mixed.contains("named-secret"));
        Assertions.assertFalse(mixed.contains("kv-secret"));
    }

    @Test
    public void testRedactKeyValueCredentialsAfterComment() {
        Assertions.assertEquals("PROPERTIES (\"password\" = ***)",
                SqlCredentialRedactor.redact("PROPERTIES (\"password\" = /* c */\n\"secret\")"));
        Assertions.assertEquals("PROPERTIES (\"password\" = ***)",
                SqlCredentialRedactor.redact("PROPERTIES (\"password\" = /* a, b */ /* c */ \"secret\")"));
    }

    @Test
    public void testRedactAwsCredentials() {
        String sql = "select * from FILES(\n" +
                "        \"path\" = \"s3://chaoyli/people.parquet\",\n" +
                "        \"format\" = \"parquet\"\n" +
                "        \"aws.s3.access_key\" = \"AKIA3NNAD3JMMNRBH\",\n" +
                "        \"aws.s3.secret_key\" = \"KnJRWyHrQP0aN4B8Wo3X5hlcIIhU9q+Zxc\",\n" +
                "        \"aws.s3.region\" = \"us-east-1\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("AKIA3NNAD3JMMNRBH"), "Access key should be redacted");
        Assertions.assertFalse(redacted.contains("KnJRWyHrQP0aN4B8Wo3X5hlcIIhU9q+Zxc"), "Secret key should be redacted");
        Assertions.assertTrue(redacted.contains("us-east-1"), "Non-sensitive values should remain");
        Assertions.assertTrue(redacted.contains("***"), "Should contain redacted marker");
    }

    @Test
    public void testRedactFilesCredentialScenarios() {
        // Case 1: INSERT INTO ... SELECT FROM FILES(...)
        String insertSelectSql = "INSERT INTO t0 SELECT * FROM FILES(\n" +
                "        \"path\" = \"s3://bucket/data.parquet\",\n" +
                "        \"format\" = \"parquet\",\n" +
                "        \"aws.s3.access_key\" = \"AKIA_INSERT_SOURCE\",\n" +
                "        \"aws.s3.secret_key\" = \"SOURCE_SECRET\"\n" +
                ")";
        String insertSelectRedacted = SqlCredentialRedactor.redact(insertSelectSql);
        String insertSelectExpected = "INSERT INTO t0 SELECT * FROM FILES(\n" +
                "        \"path\" = \"s3://bucket/data.parquet\",\n" +
                "        \"format\" = \"parquet\",\n" +
                "        \"aws.s3.access_key\" = ***,\n" +
                "        \"aws.s3.secret_key\" = ***\n" +
                ")";
        Assertions.assertEquals(insertSelectExpected, insertSelectRedacted);

        // Case 2: INSERT INTO FILES(...) SELECT ...
        String insertIntoFilesSql = "INSERT INTO FILES(\n" +
                "        \"path\" = \"s3://bucket/output/\",\n" +
                "        \"format\" = \"parquet\",\n" +
                "        \"aws.s3.access_key\" = \"AKIA_INSERT_TARGET\",\n" +
                "        \"aws.s3.secret_key\" = \"TARGET_SECRET\"\n" +
                ")\n" +
                "SELECT 1";
        String insertIntoFilesRedacted = SqlCredentialRedactor.redact(insertIntoFilesSql);
        Assertions.assertFalse(insertIntoFilesRedacted.contains("AKIA_INSERT_TARGET"),
                "FILES target access key should be redacted");
        Assertions.assertFalse(insertIntoFilesRedacted.contains("TARGET_SECRET"),
                "FILES target secret key should be redacted");
        Assertions.assertTrue(insertIntoFilesRedacted.contains("***"), "Should contain redacted marker");
    }

    @Test
    public void testMayNeedCredentialRedactionScenarios() {
        // Case 1: null/empty/plain SQL should be skipped.
        Assertions.assertFalse(SqlCredentialRedactor.mayNeedCredentialRedaction(null));
        Assertions.assertFalse(SqlCredentialRedactor.mayNeedCredentialRedaction(""));
        Assertions.assertFalse(SqlCredentialRedactor.mayNeedCredentialRedaction("SELECT 1"));
        Assertions.assertFalse(SqlCredentialRedactor.mayNeedCredentialRedaction("SELECT * FROM t0 WHERE id = 1"));

        // Case 2: direct credential markers should be detected.
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(
                "\"aws.s3.secret_key\" = \"x\""));
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(
                "CREATE USER u IDENTIFIED BY 'secret'"));
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(
                "SET PASSWORD FOR u = PASSWORD('p')"));

        // Case 3: whitespace variations in IDENTIFIED clauses should be detected.
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(
                "CREATE USER u IDENTIFIED\nBY 'secret'"));
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(
                "CREATE USER u IDENTIFIED\t BY 'secret'"));
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(
                "ALTER USER u IDENTIFIED\n  WITH mysql_native_password BY 'x'"));
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(
                "SET\n PASSWORD FOR u = PASSWORD('p')"));
<<<<<<< HEAD
=======
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(
                "CREATE EXTERNAL CATALOG sr PROPERTIES(\"starrocks.password\"=\"secret\")"));
    }

    @Test
    public void testMayNeedCredentialRedactionFindsEveryKey() {
        String filler = "[0.017456309869885445,-3.0e-05] ".repeat(500);
        for (String key : PrintableMap.SENSITIVE_KEY) {
            for (String written : List.of(key, key.toUpperCase(Locale.ROOT))) {
                Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(
                        filler + "'" + written + "'='v'" + filler), written);
            }
        }
        for (String prefix : PrintableMap.SENSITIVE_KEY_PREFIX) {
            Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction("'" + prefix + "acct'='v'"), prefix);
        }
        Assertions.assertFalse(SqlCredentialRedactor.mayNeedCredentialRedaction(filler));
        // redact() lowercases keys, and the lowercase of the Kelvin sign is an ASCII k
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction("'api_" + (char) 0x212A + "ey'='v'"));
        // the text before a key may itself be the start of a key
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction("'aws.s3.aws.s3.secret_key'='v'"));
        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction("ppasswd"));
    }

    @Test
    public void testRedactStarRocksCatalogPassword() {
        String sql = "CREATE EXTERNAL CATALOG sr PROPERTIES (\n" +
                "  \"type\" = \"starrocks\",\n" +
                "  \"starrocks.fe.http.url\" = \"127.0.0.1:8030\",\n" +
                "  \"starrocks.user\" = \"root\",\n" +
                "  \"starrocks.password\" = \"plain_secret\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);

        Assertions.assertFalse(redacted.contains("plain_secret"));
        Assertions.assertTrue(redacted.contains("\"starrocks.password\" = ***"));
    }

    @Test
    public void testPrintableMapHidesStarRocksCatalogPassword() {
        String printable = new PrintableMap<>(
                Map.of("starrocks.password", "plain_secret", "starrocks.user", "root"),
                "=", true, false, true).toString();

        Assertions.assertFalse(printable.contains("plain_secret"));
        Assertions.assertTrue(printable.contains("\"starrocks.password\" = \"***\""));
        Assertions.assertTrue(printable.contains("\"starrocks.user\" = \"root\""));
>>>>>>> 556e1a47c4e... [Enhancement][RB-3004] Reduce FE CPU cost of SQL credential redaction and vector literal parsing (#74918)
    }

    @Test
    public void testRedactAzureCredentials() {
        String sql = "CREATE EXTERNAL TABLE test (\n" +
                "    id INT\n" +
                ") ENGINE=file\n" +
                "PROPERTIES (\n" +
                "    \"path\" = \"abfs://container@account.dfs.core.windows.net/path\",\n" +
                "    \"azure.blob.shared_key\" = \"base64encodedkey==\",\n" +
                "    \"azure.blob.oauth2_client_secret\" = \"abcdefg\",\n" +
                "    \"azure.blob.sas_token\" = \"?sv=2020-08-04&ss=bfqt&srt=sco&sp=rwdlacupx\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("base64encodedkey=="), "Shared key should be redacted");
        Assertions.assertFalse(redacted.contains("abcdefg"), "oauth2_client_secret should be redacted");
        Assertions.assertFalse(redacted.contains("sv=2020-08-04"), "SAS token should be redacted");
        Assertions.assertTrue(redacted.contains("abfs://container@account.dfs.core.windows.net/path"), "Path should remain");
    }

    @Test
    public void testRedactAzureOAuth2ClientId() {
        String sql = "select * from FILES(\n" +
                "    \"path\" = \"abfs://container@account.dfs.core.windows.net/path\",\n" +
                "    \"format\" = \"parquet\",\n" +
                "    \"azure.adls2.oauth2_client_id\" = \"fab0d1b8-3af6-4e75-b934-a6f7f93dedd7\",\n" +
                "    \"azure.adls2.oauth2_client_secret\" = \"DevId_A08-MpqyRQGByA5\",\n" +
                "    \"azure.adls2.oauth2_client_endpoint\" = \"https://login.microsoftonline.com/tenant-id/oauth2/token\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("fab0d1b8-3af6-4e75-b934-a6f7f93dedd7"),
                "OAuth2 client_id should be redacted");
        Assertions.assertFalse(redacted.contains("DevId_A08-MpqyRQGByA5"),
                "OAuth2 client_secret should be redacted");
        Assertions.assertTrue(redacted.contains("oauth2_client_endpoint"),
                "oauth2_client_endpoint key should remain");
        Assertions.assertTrue(redacted.contains("https://login.microsoftonline.com"),
                "OAuth endpoint URL (non-credential) should remain");
        Assertions.assertTrue(redacted.contains("***"), "Should contain redacted marker");
    }

    @Test
    public void testRedactAzureBlobOAuth2ClientId() {
        String sql = "select * from FILES(\n" +
                "    \"path\" = \"abfs://container@blobaccount.dfs.core.windows.net/path\",\n" +
                "    \"format\" = \"parquet\",\n" +
                "    \"azure.blob.oauth2_client_id\" = \"11111111-2222-3333-4444-555555555555\",\n" +
                "    \"azure.blob.oauth2_client_secret\" = \"BlobSecret123!\",\n" +
                "    \"azure.blob.oauth2_client_endpoint\" = " +
                "        \"https://login.microsoftonline.com/blob-tenant/oauth2/token\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("11111111-2222-3333-4444-555555555555"),
                "Azure Blob OAuth2 client_id should be redacted");
        Assertions.assertFalse(redacted.contains("BlobSecret123!"),
                "Azure Blob OAuth2 client_secret should be redacted");
        Assertions.assertTrue(redacted.contains("oauth2_client_endpoint"),
                "Azure Blob oauth2_client_endpoint key should remain");
        Assertions.assertTrue(redacted.contains("https://login.microsoftonline.com"),
                "Azure Blob OAuth endpoint URL (non-credential) should remain");
        Assertions.assertTrue(redacted.contains("***"), "Should contain redacted marker");
    }

    @Test
    public void testRedactAzureAdls1OAuth2ClientId() {
        String sql = "select * from FILES(\n" +
                "    \"path\" = \"abfs://container@adls1account.dfs.core.windows.net/path\",\n" +
                "    \"format\" = \"parquet\",\n" +
                "    \"azure.adls1.oauth2_client_id\" = \"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee\",\n" +
                "    \"azure.adls1.oauth2_credential\" = \"Adls1Secret456!\",\n" +
                "    \"azure.adls1.oauth2_client_endpoint\" = " +
                "        \"https://login.microsoftonline.com/adls1-tenant/oauth2/token\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
                "Azure ADLS1 OAuth2 client_id should be redacted");
        Assertions.assertFalse(redacted.contains("Adls1Secret456!"),
                "Azure ADLS1 OAuth2 credential should be redacted");
        Assertions.assertTrue(redacted.contains("oauth2_client_endpoint"),
                "Azure ADLS1 oauth2_client_endpoint key should remain");
        Assertions.assertTrue(redacted.contains("https://login.microsoftonline.com"),
                "Azure ADLS1 OAuth endpoint URL (non-credential) should remain");
        Assertions.assertTrue(redacted.contains("***"), "Should contain redacted marker");
    }

    @Test
    public void testRedactGcpCredentials() {
        String sql = "CREATE EXTERNAL CATALOG gcs_catalog\n" +
                "PROPERTIES (\n" +
                " \"type\" = \"hive\",\n" +
                " \"gcp.gcs.service_account_private_key\" = " +
                "   \"-----BEGIN PRIVATE KEY-----\\nMIIEvQIBADANBgkqh\\n" +
                "     -----END PRIVATE KEY-----\",\n" +
                " \"gcp.gcs.service_account_private_key_id\" = \"key123456789\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("BEGIN PRIVATE KEY"), "Private key should be redacted");
        Assertions.assertFalse(redacted.contains("key123456789"), "Private key ID should be redacted");
        Assertions.assertTrue(redacted.contains("hive"), "Type should remain");
    }

    @Test
    public void testRedactIcebergCatalogCredentials() {
        String sql = "CREATE EXTERNAL CATALOG iceberg_rest PROPERTIES (\n" +
                "    \"type\" = \"iceberg\",\n" +
                "    \"iceberg.catalog.type\" = \"rest\",\n" +
                "    \"iceberg.catalog.uri\" = \"https://rest.example.com/catalog\",\n" +
                "    \"iceberg.catalog.security\" = \"oauth2\",\n" +
                "    \"iceberg.catalog.oauth2.server-uri\" = \"https://idp.example.com/oauth2/token\",\n" +
                "    \"iceberg.catalog.oauth2.credential\" = \"client-id:oauth2-client-secret\",\n" +
                "    'iceberg.catalog.oauth2.token' = 'oauth2-bearer-token',\n" +
                "    \"ICEBERG.CATALOG.REST.ACCESS-KEY-ID\" = \"rest-access-key-id\",\n" +
                "    \"iceberg.catalog.rest.secret-access-key\" = \"rest-secret-access-key\",\n" +
                "    \"iceberg.catalog.jdbc.password\" = \"jdbc-password\",\n" +
                "    \"iceberg.catalog.s3.access-key-id\" = \"s3-access-key-id\",\n" +
                "    \"iceberg.catalog.s3.secret-access-key\" = \"s3-secret-access-key\",\n" +
                "    \"iceberg.catalog.s3.session-token\" = \"s3-session-token\",\n" +
                "    \"iceberg.catalog.gcs.oauth2.token\" = \"gcs-oauth2-token\",\n" +
                "    \"iceberg.catalog.adls.sas-token.account.dfs.core.windows.net\" = \"adls-sas-token\",\n" +
                "    \"iceberg.catalog.oauth2.scope\" = \"catalog-scope\"\n" +
                ")";

        Assertions.assertTrue(SqlCredentialRedactor.mayNeedCredentialRedaction(sql));
        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("oauth2-client-secret"), "OAuth2 credential should be redacted");
        Assertions.assertFalse(redacted.contains("client-id"), "OAuth2 credential should be redacted");
        Assertions.assertFalse(redacted.contains("oauth2-bearer-token"), "OAuth2 token should be redacted");
        Assertions.assertFalse(redacted.contains("rest-access-key-id"), "REST SigV4 access key should be redacted");
        Assertions.assertFalse(redacted.contains("rest-secret-access-key"), "REST SigV4 secret key should be redacted");
        Assertions.assertFalse(redacted.contains("jdbc-password"), "JDBC password should be redacted");
        Assertions.assertFalse(redacted.contains("s3-access-key-id"), "S3FileIO access key should be redacted");
        Assertions.assertFalse(redacted.contains("s3-secret-access-key"), "S3FileIO secret key should be redacted");
        Assertions.assertFalse(redacted.contains("s3-session-token"), "S3FileIO session token should be redacted");
        Assertions.assertFalse(redacted.contains("gcs-oauth2-token"), "GCSFileIO token should be redacted");
        Assertions.assertFalse(redacted.contains("adls-sas-token"), "ADLSFileIO SAS token should be redacted");
        Assertions.assertTrue(redacted.contains("https://rest.example.com/catalog"), "Catalog URI should remain");
        Assertions.assertTrue(redacted.contains("https://idp.example.com/oauth2/token"), "OAuth2 server URI should remain");
        Assertions.assertTrue(redacted.contains("catalog-scope"), "OAuth2 scope should remain");
    }

    @Test
    public void testRedactHdfsCredentials() {
        String sql = "LOAD LABEL test_load\n" +
                "(\n" +
                "    DATA INFILE(\"hdfs://namenode:9000/path/to/file\")\n" +
                "    INTO TABLE test_table\n" +
                ")\n" +
                "WITH BROKER hdfs_broker\n" +
                "(\n" +
                "    \"hadoop.security.authentication\" = \"simple\",\n" +
                "    \"username\" = \"hdfs_user\",\n" +
                "    \"password\" = \"hdfs_password123\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("hdfs_password123"), "Hadoop password should be redacted");
        Assertions.assertFalse(redacted.contains("broker_password456"), "Broker password should be redacted");
        Assertions.assertTrue(redacted.contains("hdfs_user"), "Username can remain");
    }

    @Test
    public void testRedactFSCredentials() {
        String sql = "select * from FILES(\n" +
                "        \"path\" = \"s3://fs/people.parquet\",\n" +
                "        \"format\" = \"parquet\"\n" +
                "        \"fs.s3a.access.key\" = \"aaa\",\n" +
                "        \"fs.s3a.secret.key\" = \"bbb\",\n" +
                "        \"fs.ks3.AccessKey\" = \"ccc\",\n" +
                "        \"fs.ks3.AccessSecret\" = \"ddd\",\n" +
                "        \"fs.oss.accessKeyId\" = \"eee\",\n" +
                "        \"fs.oss.accessKeySecret\" = \"fff\",\n" +
                "        \"fs.cosn.userinfo.secretId\" = \"ggg\",\n" +
                "        \"fs.cosn.userinfo.secretKey\" = \"hhh\",\n" +
                "        \"fs.obs.access.key\" = \"iii\",\n" +
                "        \"fs.obs.secret.key\" = \"jjj\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("aaa"), "fs.s3a.access.key should be redacted");
        Assertions.assertFalse(redacted.contains("bbb"), "fs.s3a.secret.key should be redacted");
        Assertions.assertFalse(redacted.contains("ccc"), "fs.ks3.AccessKey should be redacted");
        Assertions.assertFalse(redacted.contains("ddd"), "fs.ks3.AccessSecret should be redacted");
        Assertions.assertFalse(redacted.contains("eee"), "fs.oss.accessKeyId should be redacted");
        Assertions.assertFalse(redacted.contains("fff"), "fs.oss.accessKeySecret should be redacted");
        Assertions.assertFalse(redacted.contains("ggg"), "fs.cosn.userinfo.secretId should be redacted");
        Assertions.assertFalse(redacted.contains("hhh"), "fs.cosn.userinfo.secretKey should be redacted");
        Assertions.assertFalse(redacted.contains("iii"), "fs.obs.access.key should be redacted");
        Assertions.assertFalse(redacted.contains("jjj"), "fs.obs.secret.key should be redacted");
        Assertions.assertTrue(redacted.contains("***"), "Should contain redacted marker");
    }

    @Test
    public void testRedactWithDifferentFormats() {
        // Test without spaces around equals
        String sql1 = "\"aws.s3.access_key\"=\"AKIAIOSFODNN7EXAMPLE\"";
        String redacted1 = SqlCredentialRedactor.redact(sql1);
        Assertions.assertFalse(redacted1.contains("AKIAIOSFODNN7EXAMPLE"));

        // Test without quotes on key(not supported)
        String sql2 = "aws.s3.secret_key = \"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\"";
        String redacted2 = SqlCredentialRedactor.redact(sql2);
        Assertions.assertTrue(redacted2.contains("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"));

        // Test with extra spaces
        String sql3 = "\"aws.s3.access_key\"   =   \"AKIAIOSFODNN7EXAMPLE\"";
        String redacted3 = SqlCredentialRedactor.redact(sql3);
        Assertions.assertFalse(redacted3.contains("AKIAIOSFODNN7EXAMPLE"));
    }

    @Test
    public void testCaseInsensitive() {
        String sql = "\"AWS.S3.ACCESS_KEY\" = \"AKIAIOSFODNN7EXAMPLE\",\n" +
                "\"aws.s3.SECRET_key\" = \"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\"";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("AKIAIOSFODNN7EXAMPLE"), "Should redact case-insensitive");
        Assertions.assertFalse(redacted.contains("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"), "Should redact case-insensitive");
    }

    @Test
    public void testNullAndEmptySql() {
        Assertions.assertNull(SqlCredentialRedactor.redact(null));
        Assertions.assertEquals("", SqlCredentialRedactor.redact(""));
    }

    @Test
    public void testNoCredentials() {
        String sql = "SELECT * FROM table WHERE id = 1";
        Assertions.assertEquals(sql, SqlCredentialRedactor.redact(sql));
    }

    @Test
    public void testRedactFastPathReturnsSameInstanceForNonCredentialSql() {
        // When the SQL carries no credential marker, redact() must short-circuit and return the
        // input instance as-is, without running any regex pass or allocating a new string. The
        // regex passes always rebuild the string via StringBuilder.toString(), so reference
        // equality is a precise probe that the fast path was taken. This keeps the hot audit path
        // (run on every prepared-statement execution) cheap.
        String plainQuery = "SELECT a, b, c FROM t0 JOIN t1 ON t0.id = t1.id WHERE t0.v > 10 ORDER BY a";
        Assertions.assertSame(plainQuery, SqlCredentialRedactor.redact(plainQuery));

        String insertQuery = "INSERT INTO t0 VALUES (1, 'abc'), (2, 'def')";
        Assertions.assertSame(insertQuery, SqlCredentialRedactor.redact(insertQuery));

        // Sanity: SQL that actually carries a credential marker must NOT take the fast path and
        // still gets redacted into a different string.
        String credentialSql = "CREATE USER 'u1' IDENTIFIED BY 'secret'";
        String redacted = SqlCredentialRedactor.redact(credentialSql);
        Assertions.assertNotSame(credentialSql, redacted);
        Assertions.assertEquals("CREATE USER 'u1' IDENTIFIED BY '***'", redacted);
    }

    @Test
    public void testMultipleCredentials() {
        String sql = "CREATE STORAGE VOLUME test_volume\n" +
                "TYPE = S3\n" +
                "LOCATIONS = ('s3://bucket/path')\n" +
                "PROPERTIES (\n" +
                "    \"aws.s3.access_key\" = \"AKIAIOSFODNN7EXAMPLE\",\n" +
                "    \"aws.s3.secret_key\" = \"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\",\n" +
                "    \"aws.s3.region\" = \"us-west-2\",\n" +
                "    \"aws.s3.endpoint\" = \"s3.us-west-2.amazonaws.com\"\n" +
                ")";

        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertFalse(redacted.contains("AKIAIOSFODNN7EXAMPLE"), "Access key should be redacted");
        Assertions.assertFalse(redacted.contains("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"), "Secret key should be redacted");
        Assertions.assertTrue(redacted.contains("us-west-2"), "Region should remain");
        Assertions.assertTrue(redacted.contains("s3.us-west-2.amazonaws.com"), "Endpoint should remain");

        // Count occurrences of ***
        int count = 0;
        int index = 0;
        while ((index = redacted.indexOf("***", index)) != -1) {
            count++;
            index += 3;
        }
        Assertions.assertEquals(2, count, "Should have exactly 2 redacted values");
    }

    @Test
    public void testRedactCreateAndAlterUserCredentialClauses() {
        String createPlainSql = "CREATE USER 'u1' IDENTIFIED BY 'secret'";
        Assertions.assertEquals("CREATE USER 'u1' IDENTIFIED BY '***'",
                SqlCredentialRedactor.redact(createPlainSql));

        String createPlainDoubleQuotedSql = "CREATE USER 'u1' IDENTIFIED BY \"secret\"";
        Assertions.assertEquals("CREATE USER 'u1' IDENTIFIED BY \"***\"",
                SqlCredentialRedactor.redact(createPlainDoubleQuotedSql));

        String createHashedSql = "CREATE USER 'u1' IDENTIFIED BY PASSWORD '*59C70DA2'";
        Assertions.assertEquals("CREATE USER 'u1' IDENTIFIED BY PASSWORD '***'",
                SqlCredentialRedactor.redact(createHashedSql));

        String createHashedDoubleQuotedSql = "CREATE USER 'u1' IDENTIFIED BY PASSWORD \"*59C70DA2\"";
        Assertions.assertEquals("CREATE USER 'u1' IDENTIFIED BY PASSWORD \"***\"",
                SqlCredentialRedactor.redact(createHashedDoubleQuotedSql));

        String createNativePluginSql = "CREATE USER 'u1' IDENTIFIED WITH MYSQL_NATIVE_PASSWORD AS '*59C70DA2'";
        Assertions.assertEquals("CREATE USER 'u1' IDENTIFIED WITH MYSQL_NATIVE_PASSWORD AS '***'",
                SqlCredentialRedactor.redact(createNativePluginSql));

        String createNativePluginDoubleQuotedSql = "CREATE USER 'u1' IDENTIFIED WITH MYSQL_NATIVE_PASSWORD AS "
                + "\"*59C70DA2\"";
        Assertions.assertEquals("CREATE USER 'u1' IDENTIFIED WITH MYSQL_NATIVE_PASSWORD AS \"***\"",
                SqlCredentialRedactor.redact(createNativePluginDoubleQuotedSql));

        String createLdapSql = "CREATE USER 'u1' IDENTIFIED WITH AUTHENTICATION_LDAP_SIMPLE "
                + "AS 'uid=test,dc=example,dc=io'";
        Assertions.assertEquals(createLdapSql, SqlCredentialRedactor.redact(createLdapSql));

        String createLdapDoubleQuotedSql = "CREATE USER 'u1' IDENTIFIED WITH AUTHENTICATION_LDAP_SIMPLE "
                + "AS \"uid=test,dc=example,dc=io\"";
        Assertions.assertEquals(createLdapDoubleQuotedSql, SqlCredentialRedactor.redact(createLdapDoubleQuotedSql));

        String alterPlainSql = "ALTER USER 'u1' IDENTIFIED BY 'secret'";
        Assertions.assertEquals("ALTER USER 'u1' IDENTIFIED BY '***'",
                SqlCredentialRedactor.redact(alterPlainSql));

        String alterPlainDoubleQuotedSql = "ALTER USER 'u1' IDENTIFIED BY \"secret\"";
        Assertions.assertEquals("ALTER USER 'u1' IDENTIFIED BY \"***\"",
                SqlCredentialRedactor.redact(alterPlainDoubleQuotedSql));

        String alterHashedSql = "ALTER USER 'u1' IDENTIFIED BY PASSWORD '*59C70DA2'";
        Assertions.assertEquals("ALTER USER 'u1' IDENTIFIED BY PASSWORD '***'",
                SqlCredentialRedactor.redact(alterHashedSql));

        String alterHashedDoubleQuotedSql = "ALTER USER 'u1' IDENTIFIED BY PASSWORD \"*59C70DA2\"";
        Assertions.assertEquals("ALTER USER 'u1' IDENTIFIED BY PASSWORD \"***\"",
                SqlCredentialRedactor.redact(alterHashedDoubleQuotedSql));

        String alterNativePluginSql = "ALTER USER 'u1' IDENTIFIED WITH MYSQL_NATIVE_PASSWORD BY 'secret'";
        Assertions.assertEquals("ALTER USER 'u1' IDENTIFIED WITH MYSQL_NATIVE_PASSWORD BY '***'",
                SqlCredentialRedactor.redact(alterNativePluginSql));

        String alterNativePluginDoubleQuotedSql = "ALTER USER 'u1' IDENTIFIED WITH MYSQL_NATIVE_PASSWORD BY "
                + "\"secret\"";
        Assertions.assertEquals("ALTER USER 'u1' IDENTIFIED WITH MYSQL_NATIVE_PASSWORD BY \"***\"",
                SqlCredentialRedactor.redact(alterNativePluginDoubleQuotedSql));

        String alterLdapSql = "ALTER USER 'u1' IDENTIFIED WITH AUTHENTICATION_LDAP_SIMPLE "
                + "BY 'uid=test,dc=example,dc=io'";
        Assertions.assertEquals(alterLdapSql, SqlCredentialRedactor.redact(alterLdapSql));

        String alterLdapDoubleQuotedSql = "ALTER USER 'u1' IDENTIFIED WITH AUTHENTICATION_LDAP_SIMPLE "
                + "BY \"uid=test,dc=example,dc=io\"";
        Assertions.assertEquals(alterLdapDoubleQuotedSql, SqlCredentialRedactor.redact(alterLdapDoubleQuotedSql));
    }

    @Test
    public void testRedactGroupProviderAndSecurityIntegrationCredentials() {
        // ALTER GROUP PROVIDER is the statement used to rotate an LDAP bind password, so the plain-text
        // password must not survive into the audit log.
        String alterSql = "ALTER GROUP PROVIDER ldap_gp SET (\"ldap_bind_root_pwd\" = \"rotated_secret\")";
        String alterRedacted = SqlCredentialRedactor.redact(alterSql);
        Assertions.assertFalse(alterRedacted.contains("rotated_secret"), "Bind password should be redacted");
        Assertions.assertTrue(alterRedacted.contains("***"), "Should contain redacted marker");

        String createSql = "CREATE GROUP PROVIDER ldap_gp PROPERTIES (\n" +
                "        \"type\" = \"ldap\",\n" +
                "        \"ldap_conn_url\" = \"ldaps://ldap.example.com:636\",\n" +
                "        \"ldap_bind_root_dn\" = \"cn=admin,dc=example,dc=com\",\n" +
                "        \"ldap_bind_root_pwd\" = \"bind_secret\",\n" +
                "        \"ldap_ssl_conn_trust_store_pwd\" = \"store_secret\",\n" +
                "        \"ldap_bind_base_dn\" = \"dc=example,dc=com\"\n" +
                ")";
        String createRedacted = SqlCredentialRedactor.redact(createSql);
        Assertions.assertFalse(createRedacted.contains("bind_secret"), "Bind password should be redacted");
        Assertions.assertFalse(createRedacted.contains("store_secret"), "Trust store password should be redacted");
        Assertions.assertTrue(createRedacted.contains("ldaps://ldap.example.com:636"),
                "Non-sensitive values should remain");
        Assertions.assertTrue(createRedacted.contains("cn=admin,dc=example,dc=com"),
                "Non-sensitive values should remain");

        // Security integrations carry their own key names - not the group provider's. Asserting on
        // ldap_bind_root_pwd here would pass even with security-integration coverage entirely absent,
        // because that key is the group provider's and is already covered above.
        String siSql = "CREATE SECURITY INTEGRATION ldap_si PROPERTIES("
                + "\"type\" = \"authentication_ldap_simple\","
                + "\"authentication_ldap_simple_bind_root_pwd\" = \"si_secret\","
                + "\"authentication_ldap_simple_ssl_conn_trust_store_pwd\" = \"si_store_secret\")";
        String siRedacted = SqlCredentialRedactor.redact(siSql);
        Assertions.assertFalse(siRedacted.contains("si_secret"),
                "Bind password should be redacted for security integrations too");
        Assertions.assertFalse(siRedacted.contains("si_store_secret"),
                "Trust store password should be redacted for security integrations too");

        String oauthSql = "CREATE SECURITY INTEGRATION oauth_si PROPERTIES("
                + "\"type\" = \"authentication_oauth2\", \"client_secret\" = \"oauth_secret\")";
        Assertions.assertFalse(SqlCredentialRedactor.redact(oauthSql).contains("oauth_secret"),
                "OAuth2 client_secret should be redacted");
    }

    @Test
    public void testRedactSetPasswordClause() {
        String plainSql = "SET PASSWORD = 'secret'";
        Assertions.assertEquals("SET PASSWORD = '***'", SqlCredentialRedactor.redact(plainSql));

        String doubleQuotedPlainSql = "SET PASSWORD = \"secret\"";
        Assertions.assertEquals("SET PASSWORD = \"***\"", SqlCredentialRedactor.redact(doubleQuotedPlainSql));

        String plainForUserSql = "SET PASSWORD FOR 'test'@'%' = 'secret'";
        Assertions.assertEquals("SET PASSWORD FOR 'test'@'%' = '***'",
                SqlCredentialRedactor.redact(plainForUserSql));

        String doubleQuotedPlainForUserSql = "SET PASSWORD FOR 'test'@'%' = \"secret\"";
        Assertions.assertEquals("SET PASSWORD FOR 'test'@'%' = \"***\"",
                SqlCredentialRedactor.redact(doubleQuotedPlainForUserSql));

        String sql = "SET PASSWORD FOR 'test'@'%' = PASSWORD('secret')";
        String redacted = SqlCredentialRedactor.redact(sql);
        Assertions.assertEquals("SET PASSWORD FOR 'test'@'%' = PASSWORD('***')", redacted);

        String doubleQuotedFunctionSql = "SET PASSWORD FOR 'test'@'%' = PASSWORD(\"secret\")";
        redacted = SqlCredentialRedactor.redact(doubleQuotedFunctionSql);
        Assertions.assertEquals("SET PASSWORD FOR 'test'@'%' = PASSWORD(\"***\")", redacted);
    }

    /**
     * java.regex uses NFA algorithm, it cannot guarantee O(N) complexity, might run into timeout
     * when the string is very long.
     * RE2 is O(n)
     */
    @Test
    @Timeout(10)
    public void testLongString() {
        {
            // long key
            String longString = "1234567890".repeat(104857);
            String longSql = "INSERT INTO t1 VALUES(\"" + longString + "\", 1)";
            String redacted = SqlCredentialRedactor.redact(longSql);
            Assertions.assertEquals(longSql, redacted);
        }
        {
            // long key & value
            String longString = "a".repeat(104857);
            String longSql = "ALTER TABLE t1 SET PROPERTIES(\"" + longString + "\"= \"" + longString + "\")";
            String redacted = SqlCredentialRedactor.redact(longSql);
            Assertions.assertEquals(longSql, redacted);
            longSql = "ALTER TABLE t1 SET PROPERTIES('" + longString + "'= '" + longString + "')";
            redacted = SqlCredentialRedactor.redact(longSql);
            Assertions.assertEquals(longSql, redacted);
        }
        {
            // long value
            String longString = '"' + "a".repeat(104857) + '"';
            String longSql = "ALTER  TABLE t1 SET PROPERTIES('key'= " + longString + ")";
            String redacted = SqlCredentialRedactor.redact(longSql);
            Assertions.assertEquals(longSql, redacted);
        }
    }
}
