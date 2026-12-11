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

import com.google.common.collect.ImmutableSet;
import com.google.re2j.Matcher;
import com.google.re2j.Pattern;
import com.starrocks.authentication.LDAPGroupProvider;
import com.starrocks.connector.share.credential.CloudConfigurationConstants;
import com.starrocks.fs.hdfs.HdfsFsManager;
import com.starrocks.sql.ast.CreateRoutineLoadStmt;
import com.starrocks.sql.ast.LoadStmt;

import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Utility class to redact sensitive credentials from SQL strings.
 * This is primarily used when SQL parsing fails and we need to log the original SQL statement
 * without exposing credentials in audit logs.
 */
public class SqlCredentialRedactor {

    // Set of credential keys that should be redacted.
    //
    // Seeded from PrintableMap.SENSITIVE_KEY rather than hand-copied from it: the two registries
    // exist for the same purpose - PrintableMap masks what SHOW CREATE prints, this masks what the
    // audit log records - and keeping two hand-maintained copies is what let
    // authentication_ldap_simple_bind_root_pwd, authentication_ldap_simple_ssl_conn_trust_store_pwd
    // and client_secret be masked in one and printed in plain text in the other. Adding a key to
    // PrintableMap now covers both.
    private static final Set<String> CREDENTIAL_KEYS = ImmutableSet.<String>builder()
            .addAll(PrintableMap.SENSITIVE_KEY)
            .add(CloudConfigurationConstants.AWS_S3_ACCESS_KEY)
            .add(CloudConfigurationConstants.AWS_S3_SECRET_KEY)
            .add(CloudConfigurationConstants.AWS_S3_SESSION_TOKEN)
            .add(CloudConfigurationConstants.AWS_GLUE_ACCESS_KEY)
            .add(CloudConfigurationConstants.AWS_GLUE_SECRET_KEY)
            .add(CloudConfigurationConstants.AWS_GLUE_SESSION_TOKEN)
            .add(CloudConfigurationConstants.AZURE_BLOB_SHARED_KEY)
            .add(CloudConfigurationConstants.AZURE_BLOB_SAS_TOKEN)
            .add(CloudConfigurationConstants.AZURE_BLOB_OAUTH2_CLIENT_ID)
            .add(CloudConfigurationConstants.AZURE_BLOB_OAUTH2_CLIENT_SECRET)
            .add(CloudConfigurationConstants.AZURE_ADLS1_OAUTH2_CLIENT_ID)
            .add(CloudConfigurationConstants.AZURE_ADLS1_OAUTH2_CREDENTIAL)
            .add(CloudConfigurationConstants.AZURE_ADLS2_SHARED_KEY)
            .add(CloudConfigurationConstants.AZURE_ADLS2_OAUTH2_CLIENT_ID)
            .add(CloudConfigurationConstants.AZURE_ADLS2_SAS_TOKEN)
            .add(CloudConfigurationConstants.AZURE_ADLS2_OAUTH2_CLIENT_SECRET)
            .add(CloudConfigurationConstants.GCP_GCS_SERVICE_ACCOUNT_PRIVATE_KEY)
            .add(CloudConfigurationConstants.GCP_GCS_SERVICE_ACCOUNT_PRIVATE_KEY_ID)
            .add(CloudConfigurationConstants.HDFS_PASSWORD)
            .add(CloudConfigurationConstants.HDFS_PASSWORD_DEPRECATED)
            .add(CloudConfigurationConstants.HDFS_KERBEROS_KEYTAB_DEPRECATED)
            .add(CloudConfigurationConstants.HADOOP_KERBEROS_KEYTAB)
            .add(CloudConfigurationConstants.HDFS_KERBEROS_KEYTAB_CONTENT_DEPRECATED)
            .add(CloudConfigurationConstants.HADOOP_KERBEROS_KEYTAB_CONTENT)
            .add(CloudConfigurationConstants.ALIYUN_OSS_ACCESS_KEY)
            .add(CloudConfigurationConstants.ALIYUN_OSS_SECRET_KEY)
            .add(CloudConfigurationConstants.TENCENT_COS_ACCESS_KEY)
            .add(CloudConfigurationConstants.TENCENT_COS_SECRET_KEY)
            .add(CreateRoutineLoadStmt.CONFLUENT_SCHEMA_REGISTRY_URL)
            .add(HdfsFsManager.FS_S3A_ACCESS_KEY)
            .add(HdfsFsManager.FS_S3A_SECRET_KEY)
            .add(HdfsFsManager.FS_KS3_ACCESS_KEY)
            .add(HdfsFsManager.FS_KS3_SECRET_KEY)
            .add(HdfsFsManager.FS_OSS_ACCESS_KEY)
            .add(HdfsFsManager.FS_OSS_SECRET_KEY)
            .add(HdfsFsManager.FS_COS_ACCESS_KEY)
            .add(HdfsFsManager.FS_COS_SECRET_KEY)
            .add(HdfsFsManager.FS_OBS_ACCESS_KEY)
            .add(HdfsFsManager.FS_OBS_SECRET_KEY)
            .add(HdfsFsManager.FS_TOS_ACCESS_KEY)
            .add(HdfsFsManager.FS_TOS_SECRET_KEY)
            .add(LoadStmt.BOS_SECRET_ACCESSKEY)
            .add("password")
            .add("passwd")
            .add("pwd")
            // CREATE / ALTER GROUP PROVIDER carries these in plain text in the statement itself,
            // which is what lands in the audit log. (The security integration equivalents,
            // authentication_ldap_simple_*_pwd and client_secret, come in with SENSITIVE_KEY above.)
            .add(LDAPGroupProvider.LDAP_PROP_ROOT_PWD_KEY)
            .add(LDAPGroupProvider.LDAP_SSL_CONN_TRUST_STORE_PWD)
            .add("property.sasl.password")
            .add("broker.password")
            .add("api_key")
            .build();

    // Lowercase set for O(1) lookup (case-insensitive matching)
    private static final Set<String> CREDENTIAL_KEYS_LOWERCASE = new HashSet<>();

    static {
        for (String key : CREDENTIAL_KEYS) {
            CREDENTIAL_KEYS_LOWERCASE.add(key.toLowerCase(Locale.ROOT));
        }
    }

    // Simplified pattern to match any key-value pair in SQL
    // This pattern handles cases like:
    // "key"="value"
    // 'key'='value'
    // key=value
    // 'key='value
    // "key="value
    // 'key=value'
    // "key=value"
    // key'=value'
    // key"=value"
    // key'='value
    // key"="value
    // Values can contain spaces and span multiple lines, separated by commas
    // A prefixed key (PrintableMap.SENSITIVE_KEY_PREFIX) ends with a variable suffix such as a storage account
    // host name, which can be up to 253 characters.
    private static final int MAX_KEY_LENGTH = Math.max(
            CREDENTIAL_KEYS.stream().map(String::length).max(Integer::compareTo).orElse(1),
            PrintableMap.SENSITIVE_KEY_PREFIX.stream().map(p -> p.length() + 253).max(Integer::compareTo).orElse(1));
    // NOTE: MAX_KEY_LENGTH is used to avoid matching too many characters of a long string
    private static final Pattern KEY_VALUE_PATTERN = Pattern.compile(
            "([\"'])" +                                    // quote
                    "([^\"'=\\s,()]{1," + MAX_KEY_LENGTH + "})" + // key
                    "([\"'])" +                                  // quote
                    "\\s*=\\s*" +                                 // =
                    "(?:'((?:[^'\\\\]|\\\\.)*)'|\"((?:[^\"\\\\]|\\\\.)*)\"|([^,()\\n]*))",
            Pattern.DOTALL | Pattern.MULTILINE
    );

    private static final Pattern IDENTIFIED_BY_PATTERN = Pattern.compile(
            "(IDENTIFIED\\s+BY\\s+(?:PASSWORD\\s+)?)" +
                    "(?:'((?:[^'\\\\]|\\\\.)*)'|\"((?:[^\"\\\\]|\\\\.)*)\")",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL | Pattern.MULTILINE
    );

    private static final Pattern IDENTIFIED_WITH_PATTERN = Pattern.compile(
            "(IDENTIFIED\\s+WITH\\s+)" +
                    "([^\\s]+)" +
                    "(\\s+(?:BY|AS)\\s+)" +
                    "(?:'((?:[^'\\\\]|\\\\.)*)'|\"((?:[^\"\\\\]|\\\\.)*)\")",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL | Pattern.MULTILINE
    );

    private static final Pattern SET_PASSWORD_PATTERN = Pattern.compile(
            "(SET\\s+PASSWORD(?:\\s+FOR\\s+.+?)?\\s*=\\s*(?:PASSWORD\\s*\\()?)" +
                    "(?:'((?:[^'\\\\]|\\\\.)*)'|\"((?:[^\"\\\\]|\\\\.)*)\")" +
                    "(\\s*\\))?",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL | Pattern.MULTILINE
    );

    private static final String LDAP_SIMPLE_AUTH_PLUGIN = "AUTHENTICATION_LDAP_SIMPLE";

    /**
     * Cheap check for whether {@link #redact(String)} might change the SQL. Used on hot paths (e.g. query profiles)
     * to skip full redaction when the text has no credential-related markers.
     */
    public static boolean mayNeedCredentialRedaction(String sql) {
        if (sql == null || sql.isEmpty()) {
            return false;
        }
        String lower = sql.toLowerCase(Locale.ROOT);
        for (String key : CREDENTIAL_KEYS_LOWERCASE) {
            if (lower.indexOf(key) >= 0) {
                return true;
            }
        }
        for (String prefix : PrintableMap.SENSITIVE_KEY_PREFIX) {
            if (lower.indexOf(prefix) >= 0) {
                return true;
            }
        }
        // "password" is already in CREDENTIAL_KEYS_LOWERCASE, so "set password"
        // (with any whitespace) is caught by the loop above. Only "identified"
        // needs a separate check — a single keyword avoids false negatives from
        // whitespace variations like IDENTIFIED\nBY or IDENTIFIED\tWITH.
        return lower.contains("identified");
    }

    /**
     * Redact sensitive credentials from SQL string.
     *
     * @param sql the SQL string that may contain credentials
     * @return the SQL string with credentials redacted
     */
    public static String redact(String sql) {
        if (sql == null || sql.isEmpty()) {
            return sql;
        }

        // Fast path: most statements carry no credentials. Skip the regex passes (and their
        // StringBuilder allocations) entirely when there is no credential marker. This guards the
        // hot audit path (ConnectProcessor.formatStmt redacts every statement as defense in depth),
        // which is otherwise re-run on every prepared-statement execution and shows up as FE CPU.
        if (!mayNeedCredentialRedaction(sql)) {
            return sql;
        }

        sql = redactKeyValueCredentials(sql);
        sql = redactNamedArgumentCredentials(sql);
        sql = redactSqlCredentialClause(sql, IDENTIFIED_BY_PATTERN, 1, 2, 3);
        sql = redactIdentifiedWithClause(sql);
        sql = redactSqlCredentialClause(sql, SET_PASSWORD_PATTERN, 1, 2, 3, 4);
        return sql;
    }

    private static String redactKeyValueCredentials(String sql) {
        Matcher matcher = KEY_VALUE_PATTERN.matcher(sql);
        StringBuilder result = new StringBuilder(sql.length() + 100);

        int lastEnd = 0;
        while (matcher.find()) {
            String keyPrefix = matcher.group(1) != null ? matcher.group(1) : "";
            String key = matcher.group(2);
            String keySuffix = matcher.group(3) != null ? matcher.group(3) : "";

            // Check if this key should be redacted (case-insensitive)
            if (isCredentialKey(key)) {
                // Append text before the match
                result.append(sql, lastEnd, matcher.start());

                // Build replacement for redacted value
                String replacement;
                if (matcher.group(4) != null && matcher.group(5) != null) {
                    // Quoted value case
                    String valueQuote = matcher.group(4);
                    replacement = keyPrefix + key + keySuffix + " = " + valueQuote + CredentialMask.SHORT + valueQuote;
                } else {
                    // Unquoted value case
                    replacement = keyPrefix + key + keySuffix + " = " + CredentialMask.SHORT;
                }
                result.append(replacement);
            } else {
                // Not a credential key, append original match
                result.append(sql, lastEnd, matcher.end());
            }
            lastEnd = matcher.end();
        }

        // Append remaining text
        result.append(sql, lastEnd, sql.length());
        return result.toString();
    }

    // Named function arguments: key => 'value', for example http_request(password => 'secret').
    // The key is a bare (or backquoted) identifier followed by "=>", so KEY_VALUE_PATTERN, which
    // needs a quoted key and "=", does not match it. Only string literals are redacted; a doubled
    // quote ('' or "") or a backslash escape inside the literal is part of the value.
    // The statement is scanned from one "=>" to the next instead of with a regex: such a regex starts
    // with the key, not with a literal, so re2j runs it from every character of the statement.
    private static String redactNamedArgumentCredentials(String sql) {
        StringBuilder result = null;
        int copied = 0;
        // End of the previous named argument with a literal value. The next argument starts after it,
        // so a "=>" inside that literal is not taken for another argument.
        int previousEnd = 0;
        int arrow = sql.indexOf("=>");
        while (arrow >= 0) {
            int searchFrom = arrow + 2;

            int keyEnd = arrow;
            while (keyEnd > 0 && isWhitespace(sql.charAt(keyEnd - 1))) {
                keyEnd--;
            }
            if (keyEnd > 0 && sql.charAt(keyEnd - 1) == '`') {
                keyEnd--;
            }
            int keyStart = keyEnd;
            while (keyStart > 0 && isIdentifierChar(sql.charAt(keyStart - 1))) {
                keyStart--;
            }
            int argumentStart = keyStart > 0 && sql.charAt(keyStart - 1) == '`' ? keyStart - 1 : keyStart;
            // The key must not be the suffix of a longer name such as my_password, t.password or a$password
            boolean isKey = keyStart < keyEnd && !Character.isDigit(sql.charAt(keyStart)) &&
                    (argumentStart == 0 ||
                            (argumentStart > previousEnd && !isNamePartChar(sql.charAt(argumentStart - 1))));

            int open = arrow + 2;
            while (open < sql.length() && isWhitespace(sql.charAt(open))) {
                open++;
            }
            int close = isKey && open < sql.length() && (sql.charAt(open) == '\'' || sql.charAt(open) == '"') ?
                    stringLiteralEnd(sql, open) : -1;
            if (close >= 0) {
                if (isCredentialKey(sql.substring(keyStart, keyEnd))) {
                    if (result == null) {
                        result = new StringBuilder(sql.length() + 32);
                    }
                    // the key and "=>" are kept as written
                    result.append(sql, copied, open + 1).append(CredentialMask.SHORT).append(sql.charAt(open));
                    copied = close + 1;
                }
                previousEnd = close + 1;
                searchFrom = close + 1;
            }
            arrow = sql.indexOf("=>", searchFrom);
        }
        if (result == null) {
            return sql;
        }
        return result.append(sql, copied, sql.length()).toString();
    }

    // Returns the index of the quote that closes the string literal opened at sql[open], or -1.
    // Without a closing quote, the literal is taken to end at its last doubled quote, if it has one.
    private static int stringLiteralEnd(String sql, int open) {
        char quote = sql.charAt(open);
        int lastDoubledQuote = -1;
        int i = open + 1;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (c == '\\') {
                if (i + 1 == sql.length()) {
                    break;
                }
                i += 2;
            } else if (c != quote) {
                i++;
            } else if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                lastDoubledQuote = i;
                i += 2;
            } else {
                return i;
            }
        }
        return lastDoubledQuote;
    }

    private static boolean isIdentifierChar(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
    }

    // A character that, before a key, makes the key part of a longer (qualified or quoted) name
    private static boolean isNamePartChar(char c) {
        return isIdentifierChar(c) || c == '$' || c == '.' || c == '`';
    }

    // The characters of \s in the redaction patterns (re2j)
    private static boolean isWhitespace(char c) {
        return c == ' ' || c == '\t' || c == '\n' || c == '\f' || c == '\r';
    }

    private static boolean isCredentialKey(String key) {
        String lower = key.toLowerCase(Locale.ROOT);
        if (CREDENTIAL_KEYS_LOWERCASE.contains(lower)) {
            return true;
        }
        for (String prefix : PrintableMap.SENSITIVE_KEY_PREFIX) {
            if (lower.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    private static String redactIdentifiedWithClause(String sql) {
        Matcher matcher = IDENTIFIED_WITH_PATTERN.matcher(sql);
        StringBuilder result = new StringBuilder(sql.length() + 32);
        int lastEnd = 0;
        while (matcher.find()) {
            result.append(sql, lastEnd, matcher.start());

            String plugin = matcher.group(2);
            if (LDAP_SIMPLE_AUTH_PLUGIN.equalsIgnoreCase(plugin)) {
                result.append(sql, matcher.start(), matcher.end());
            } else {
                result.append(matcher.group(1)).append(plugin).append(matcher.group(3));
                if (matcher.group(4) != null) {
                    result.append('\'').append(CredentialMask.SHORT).append('\'');
                } else if (matcher.group(5) != null) {
                    result.append('"').append(CredentialMask.SHORT).append('"');
                } else {
                    result.append(CredentialMask.SHORT);
                }
            }
            lastEnd = matcher.end();
        }

        result.append(sql, lastEnd, sql.length());
        return result.toString();
    }

    private static String redactSqlCredentialClause(String sql, Pattern pattern,
                                                    int prefixGroup, int singleQuotedGroup, int doubleQuotedGroup) {
        return redactSqlCredentialClause(sql, pattern, prefixGroup, singleQuotedGroup, doubleQuotedGroup, 0);
    }

    private static String redactSqlCredentialClause(String sql, Pattern pattern, int prefixGroup,
                                                    int singleQuotedGroup, int doubleQuotedGroup, int suffixGroup) {
        Matcher matcher = pattern.matcher(sql);
        StringBuilder result = new StringBuilder(sql.length() + 32);
        int lastEnd = 0;
        while (matcher.find()) {
            result.append(sql, lastEnd, matcher.start());

            result.append(matcher.group(prefixGroup));
            if (matcher.group(singleQuotedGroup) != null) {
                result.append('\'').append(CredentialMask.SHORT).append('\'');
            } else if (matcher.group(doubleQuotedGroup) != null) {
                result.append('"').append(CredentialMask.SHORT).append('"');
            } else {
                result.append(CredentialMask.SHORT);
            }
            if (suffixGroup > 0 && matcher.group(suffixGroup) != null) {
                result.append(matcher.group(suffixGroup));
            }
            lastEnd = matcher.end();
        }

        result.append(sql, lastEnd, sql.length());
        return result.toString();
    }
}
