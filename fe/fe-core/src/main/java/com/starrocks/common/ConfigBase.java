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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/common/ConfigBase.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.common;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.starrocks.authentication.SecurityIntegration;
import com.starrocks.common.util.CredentialMask;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.Util;
import com.starrocks.qe.ConnectContext;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.AdminSetConfigStmt;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TSetConfigRequest;
import com.starrocks.thrift.TSetConfigResponse;
import com.starrocks.thrift.TStatus;
import com.starrocks.thrift.TStatusCode;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class ConfigBase {
    private static final Logger LOG = LogManager.getLogger(ConfigBase.class);

    @Retention(RetentionPolicy.RUNTIME)
    public @interface ConfField {
        boolean mutable() default false;

        String comment() default "";

        /**
         * alias for a configuration defined in Config, used for compatibility reason.
         * when changing a configuration name, you can put the old name in alias annotation.
         * <p>
         * usage: @ConfField(alias = {"old_name1", "old_name2"})
         *
         * @return an array of alias names
         */
        String[] aliases() default {};

        /**
         * Whether the value is a credential (password, secret key, token, ...). ADMIN SHOW FRONTEND CONFIG and
         * the /variable page report a set value as {@link CredentialMask#LONG}; the field keeps the real value.
         */
        boolean sensitive() default false;

        /** Whether an explicitly empty property is loaded instead of treated as absent. */
        boolean acceptEmpty() default false;
    }

    // An empty value stays empty, so the output still tells an unset credential from a set one.
    static String maskIfSensitive(ConfField anno, String value) {
        if (anno.sensitive() && !Strings.isNullOrEmpty(value)) {
            return CredentialMask.LONG;
        }
        return value;
    }

    // Same as maskIfSensitive(ConfField, String), for the config named key (its name or an alias). An unknown key is
    // not masked.
    public static String maskIfSensitive(String key, String value) {
        if (sensitiveConfigNames.contains(key) && !Strings.isNullOrEmpty(value)) {
            return CredentialMask.LONG;
        }
        return value;
    }

    protected Properties props;
    private static boolean isPersisted = false;
    private static String configPath;
    protected static Field[] configFields;
    protected static Map<String, Field> allMutableConfigs = new HashMap<>();
    // The names and aliases of the sensitive configs, so that maskIfSensitive(String, String) need not scan
    // configFields: it runs for every parameter of a request uri that is logged, before authentication.
    private static Set<String> sensitiveConfigNames = ImmutableSet.of();

    public void init(String propFile) throws Exception {
        configPath = propFile;
        configFields = this.getClass().getFields();
        initAllMutableConfigs();
        initSensitiveConfigNames();
        props = new Properties();
        try (FileReader reader = new FileReader(propFile)) {
            props.load(reader);
        }
        if (Files.isWritable(Path.of(propFile)) && !Util.isRunningInContainer()) {
            isPersisted = true;
        }

        replacedByEnv();
        setFields();
    }

    public static boolean isIsPersisted() {
        return isPersisted;
    }

    public static void initAllMutableConfigs() {
        for (Field field : configFields) {
            ConfField confField = field.getAnnotation(ConfField.class);
            if (confField == null || !confField.mutable()) {
                continue;
            }
            allMutableConfigs.put(field.getName(), field);
            for (String aliasName : confField.aliases()) {
                allMutableConfigs.put(aliasName, field);
            }
        }
    }

    private static void initSensitiveConfigNames() {
        ImmutableSet.Builder<String> names = ImmutableSet.builder();
        for (Field field : configFields) {
            ConfField confField = field.getAnnotation(ConfField.class);
            if (confField != null && confField.sensitive()) {
                names.add(field.getName()).add(confField.aliases());
            }
        }
        sensitiveConfigNames = names.build();
    }

    public static Map<String, Field> getAllMutableConfigs() {
        return allMutableConfigs;
    }

    public static HashMap<String, String> dump() throws Exception {
        HashMap<String, String> map = new HashMap<String, String>();
        Field[] fields = configFields;
        for (Field f : fields) {
            ConfField anno = f.getAnnotation(ConfField.class);
            if (anno == null) {
                continue;
            }
            String value;
            if (f.getType().isArray()) {
                switch (f.getType().getSimpleName()) {
                    case "short[]":
                        value = Arrays.toString((short[]) f.get(null));
                        break;
                    case "int[]":
                        value = Arrays.toString((int[]) f.get(null));
                        break;
                    case "long[]":
                        value = Arrays.toString((long[]) f.get(null));
                        break;
                    case "double[]":
                        value = Arrays.toString((double[]) f.get(null));
                        break;
                    case "boolean[]":
                        value = Arrays.toString((boolean[]) f.get(null));
                        break;
                    case "String[]":
                        value = Arrays.toString((String[]) f.get(null));
                        break;
                    default:
                        throw new InvalidConfException("unknown type: " + f.getType().getSimpleName());
                }
            } else {
                value = f.get(null).toString();
            }
            map.put(f.getName(), maskIfSensitive(anno, value));
        }
        return map;
    }

    private void replacedByEnv() throws InvalidConfException {
        Pattern pattern = Pattern.compile("\\$\\{([^\\}]*)\\}");
        for (String key : props.stringPropertyNames()) {
            String value = props.getProperty(key);
            Matcher m = pattern.matcher(value);
            while (m.find()) {
                String envValue = System.getProperty(m.group(1));
                envValue = (envValue != null) ? envValue : System.getenv(m.group(1));
                if (envValue != null) {
                    value = value.replace("${" + m.group(1) + "}", envValue);
                } else {
                    throw new InvalidConfException("no such env variable: " + m.group(1));
                }
            }
            props.setProperty(key, value);
        }
    }

    public String getConfigValue(String confKey, String[] aliases) {
        return getConfigValue(confKey, aliases, false);
    }

    private String getConfigValue(String confKey, String[] aliases, boolean acceptEmpty) {
        String confVal = props.getProperty(confKey);
        if (isMissingConfigValue(confVal, acceptEmpty)) {
            for (String aliasName : aliases) {
                confVal = props.getProperty(aliasName);
                if (!isMissingConfigValue(confVal, acceptEmpty)) {
                    break;
                }
            }
        }

        return confVal;
    }

    private static boolean isMissingConfigValue(String value, boolean acceptEmpty) {
        return value == null || (!acceptEmpty && value.isEmpty());
    }

    private void setFields() throws Exception {
        Field[] fields = configFields;
        for (Field f : fields) {
            // ensure that field has "@ConfField" annotation
            ConfField anno = f.getAnnotation(ConfField.class);
            if (anno == null) {
                continue;
            }

            // ensure that field has property string
            String confVal = getConfigValue(f.getName(), anno.aliases(), anno.acceptEmpty());
            if (isMissingConfigValue(confVal, anno.acceptEmpty())) {
                continue;
            }

            setConfigField(f, confVal);
        }
    }

    private static boolean isValidIPv4(String ip) {
        String[] parts = ip.split("\\.", -1);
        if (parts.length != 4) {
            return false;
        }
        for (String part : parts) {
            if (part.isEmpty()) {
                return false;
            }
            try {
                int val = Integer.parseInt(part);
                if (val < 0 || val > 255) {
                    return false;
                }
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return true;
    }

    private static void validateConfValue(Field f, String[] arrayArgs, String confVal)
            throws InvalidConfException {
        // TODO: refactor to allow register custom validator for each config field
        switch (f.getName()) {
            case "authentication_ldap_simple_conn_timeout_ms":
            case "authentication_ldap_simple_conn_read_timeout_ms":
            case "authentication_ldap_simple_max_retries":
            case "authentication_ldap_simple_retry_interval_ms":
                int ldapValue = Integer.parseInt(confVal);
                int ldapMin = f.getName().equals("authentication_ldap_simple_max_retries") ? 0 : 1;
                int ldapMax = f.getName().equals("authentication_ldap_simple_max_retries") ? 5 :
                        (f.getName().equals("authentication_ldap_simple_retry_interval_ms") ? 10000 : 300000);
                if (ldapValue < ldapMin || ldapValue > ldapMax) {
                    throw new InvalidConfException("'" + f.getName() + "' must be in [" + ldapMin + ", " +
                            ldapMax + "], current value: " + confVal);
                }
                break;
            case "authentication_chain":
                Set<String> argsSet = new HashSet<>(Arrays.asList(arrayArgs));
                if (!f.getType().equals(String[].class)
                        || argsSet.size() != arrayArgs.length
                        || !argsSet.contains(SecurityIntegration.AUTHENTICATION_CHAIN_MECHANISM_NATIVE)) {
                    throw new InvalidConfException("'authentication_chain' configuration invalid, " +
                            "'native' must be in the list, and cannot have duplicates, current value: "
                            + confVal);
                }
                break;
            case "group_provider_http_connect_timeout_ms":
            case "group_provider_http_read_timeout_ms":
                // URLConnection reads 0 as "no timeout" - the unbounded read these exist to prevent - and
                // rejects a negative value with an unchecked exception that would surface on the journal
                // replay thread. Neither may reach the setter.
                int timeoutMs = Integer.parseInt(confVal);
                if (timeoutMs <= 0) {
                    throw new InvalidConfException("'" + f.getName() + "' must be a positive number of " +
                            "milliseconds, current value: " + confVal);
                }
                break;
            case "initial_root_password_mode":
                if (!confVal.equalsIgnoreCase("empty")
                        && !confVal.equalsIgnoreCase("generate")
                        && !confVal.equalsIgnoreCase("hash")) {
                    throw new InvalidConfException("'initial_root_password_mode' must be one of empty, generate, or "
                            + "hash. Current value: " + confVal);
                }
                break;
            case "starmgr_grpc_server_max_worker_threads":
                // The starmgr gRPC executor needs at least one thread: in fe.conf a smaller value would stop FE
                // from starting, and a running pool ignores it, so ADMIN SET FRONTEND CONFIG must not accept it.
                if (Integer.parseInt(confVal) < 1) {
                    throw new InvalidConfException("'starmgr_grpc_server_max_worker_threads' must be at least 1, " +
                            "current value: " + confVal);
                }
                break;
            case "db_used_data_quota_update_interval_secs":
                int intVal = Integer.parseInt(confVal);
                if (intVal < 30) {
                    throw new InvalidConfException("'db_used_data_quota_update_interval_secs' configuration " +
                            "must be at least 30 seconds, current value: " + confVal);
                }
                break;
            case "label_clean_interval_second":
                // The value drives Daemon.run()'s Thread.sleep(): 0 spins the label cleaner and a
                // negative value throws IllegalArgumentException, which escapes the daemon loop and
                // kills the cleaner thread for good.
                int labelCleanInterval = Integer.parseInt(confVal);
                if (labelCleanInterval <= 0) {
                    throw new InvalidConfException("'label_clean_interval_second' configuration " +
                            "must be greater than 0, current value: " + confVal);
                }
                break;
            case "http_request_allow_private_in_allowlist":
                if (!confVal.equalsIgnoreCase("true") && !confVal.equalsIgnoreCase("false")) {
                    throw new InvalidConfException(
                            "'http_request_allow_private_in_allowlist' must be 'true' or 'false'. Current value: "
                                    + confVal);
                }
                break;
            case "http_request_ssl_verification_required":
                if (!confVal.equalsIgnoreCase("true") && !confVal.equalsIgnoreCase("false")) {
                    throw new InvalidConfException(
                            "'http_request_ssl_verification_required' must be 'true' or 'false'. Current value: "
                                    + confVal);
                }
                break;
            case "query_queue_slots_estimator_strategy":
                if (!confVal.equalsIgnoreCase("PBE")
                        && !confVal.equalsIgnoreCase("MBE")
                        && !confVal.equalsIgnoreCase("CBE")
                        && !confVal.equalsIgnoreCase("MAX")
                        && !confVal.equalsIgnoreCase("MIN")) {
                    throw new InvalidConfException("'query_queue_slots_estimator_strategy' must be one of PBE, "
                            + "MBE, CBE, MAX, or MIN. Current value: " + confVal);
                }
                break;
            case "default_mv_refresh_mode":
                // Must accept exactly what PropertyAnalyzer#analyzeRefreshMode accepts for the
                // refresh_mode property: AUTO is implemented but deliberately not selectable.
                if (!confVal.equalsIgnoreCase("PCT") && !confVal.equalsIgnoreCase("INCREMENTAL")) {
                    throw new InvalidConfException("'default_mv_refresh_mode' must be one of PCT or INCREMENTAL. "
                            + "Current value: " + confVal);
                }
                break;
            case "http_request_security_level":
                int securityLevel = Integer.parseInt(confVal);
                if (securityLevel < 1 || securityLevel > 4) {
                    throw new InvalidConfException("'http_request_security_level' must be between 1 and 4. " +
                            "1=TRUSTED, 2=PUBLIC, 3=RESTRICTED, 4=PARANOID. Current value: " + confVal);
                }
                break;
            case "http_request_ip_allowlist":
                // Validate comma-separated IPv4 address list
                // Valid: "192.168.1.1" or "10.0.0.1, 172.16.0.1"
                if (!confVal.isEmpty()) {
                    String[] ips = confVal.split(",");
                    for (String ip : ips) {
                        String trimmed = ip.trim();
                        if (trimmed.isEmpty()) {
                            throw new InvalidConfException(
                                    "Invalid 'http_request_ip_allowlist': empty value between commas. " +
                                            "Current value: '" + confVal + "'");
                        }
                        if (!isValidIPv4(trimmed)) {
                            throw new InvalidConfException(
                                    "Invalid 'http_request_ip_allowlist': '" + trimmed + "' is not a valid IPv4 address. " +
                                            "Each octet must be 0-255. Expected format: '192.168.1.1' or '10.0.0.1,172.16.0.1'");
                        }
                    }
                }
                break;
            case "http_request_host_allowlist_regexp":
                // Validate each regex pattern in comma-separated list
                if (!confVal.isEmpty()) {
                    String[] patterns = confVal.split(",");
                    for (String pattern : patterns) {
                        String trimmed = pattern.trim();
                        if (!trimmed.isEmpty()) {
                            try {
                                Pattern.compile(trimmed);
                            } catch (Exception e) {
                                throw new InvalidConfException(
                                        "'http_request_host_allowlist_regexp' contains invalid regex pattern '" +
                                                trimmed + "': " + e.getMessage());
                            }
                        }
                    }
                }
                break;
            default:
                break;
        }
    }

    private static class ParsedConfigValue {
        private final String confVal;
        private final Object parsedValue;

        private ParsedConfigValue(String confVal, Object parsedValue) {
            this.confVal = confVal;
            this.parsedValue = parsedValue;
        }
    }

    private static ParsedConfigValue parseAndValidateConfigField(Field f, String confVal) throws Exception {
        confVal = confVal.trim();
        boolean isEmpty = confVal.isEmpty();
        String[] sa = confVal.split(",");
        for (int i = 0; i < sa.length; i++) {
            sa[i] = sa[i].trim();
        }

        validateConfValue(f, sa, confVal);

        Object parsedValue;
        switch (f.getType().getSimpleName()) {
            case "short":
                parsedValue = Short.parseShort(confVal);
                break;
            case "int":
                parsedValue = Integer.parseInt(confVal);
                break;
            case "long":
                parsedValue = Long.parseLong(confVal);
                break;
            case "double":
                parsedValue = Double.parseDouble(confVal);
                break;
            case "boolean":
                parsedValue = Boolean.parseBoolean(confVal);
                break;
            case "String":
                parsedValue = confVal;
                break;
            case "short[]":
                short[] sha = isEmpty ? new short[0] : new short[sa.length];
                for (int i = 0; i < sha.length; i++) {
                    sha[i] = Short.parseShort(sa[i]);
                }
                parsedValue = sha;
                break;
            case "int[]":
                int[] ia = isEmpty ? new int[0] : new int[sa.length];
                for (int i = 0; i < ia.length; i++) {
                    ia[i] = Integer.parseInt(sa[i]);
                }
                parsedValue = ia;
                break;
            case "long[]":
                long[] la = isEmpty ? new long[0] : new long[sa.length];
                for (int i = 0; i < la.length; i++) {
                    la[i] = Long.parseLong(sa[i]);
                }
                parsedValue = la;
                break;
            case "double[]":
                double[] da = isEmpty ? new double[0] : new double[sa.length];
                for (int i = 0; i < da.length; i++) {
                    da[i] = Double.parseDouble(sa[i]);
                }
                parsedValue = da;
                break;
            case "boolean[]":
                boolean[] ba = isEmpty ? new boolean[0] : new boolean[sa.length];
                for (int i = 0; i < ba.length; i++) {
                    ba[i] = Boolean.parseBoolean(sa[i]);
                }
                parsedValue = ba;
                break;
            case "String[]":
                parsedValue = isEmpty ? new String[0] : sa;
                break;
            default:
                throw new InvalidConfException("unknown type: " + f.getType().getSimpleName());
        }
        return new ParsedConfigValue(confVal, parsedValue);
    }

    public static void setConfigField(Field f, String confVal) throws Exception {
        ParsedConfigValue parsedConfigValue = parseAndValidateConfigField(f, confVal);
        f.set(null, parsedConfigValue.parsedValue);
    }

    public static synchronized void setMutableConfig(String key, String value,
                                                     boolean isPersisted, String userIdentity) throws InvalidConfException {
        Field field = allMutableConfigs.get(key);
        if (field == null) {
            throw new InvalidConfException(ErrorCode.ERROR_CONFIG_NOT_EXIST, key);
        }

        ParsedConfigValue parsedConfigValue;
        try {
            parsedConfigValue = parseAndValidateConfigField(field, value);
        } catch (Exception e) {
            throw new InvalidConfException("Failed to set config '" + key + "'. err: " + e.getMessage());
        }

        if (isPersisted) {
            if (!ConfigBase.isIsPersisted()) {
                String errMsg = "set persisted config failed, because current running mode is not persisted";
                LOG.warn(errMsg);
                throw new InvalidConfException(errMsg);
            }

            try {
                // Under the config's own name, which loading reads before any alias: written under the alias it was
                // set by, the value would be shadowed on restart by that name or by an alias listed earlier
                appendPersistedProperties(field.getName(), field.getAnnotation(ConfField.class),
                        parsedConfigValue.confVal, userIdentity);
            } catch (IOException e) {
                throw new InvalidConfException("Failed to set config '" + key + "'. err: " + e.getMessage());
            }
        }

        try {
            field.set(null, parsedConfigValue.parsedValue);
        } catch (Exception e) {
            throw new InvalidConfException("Failed to set config '" + key + "'. err: " + e.getMessage());
        }

        // The value as it is set and persisted: e.g. a blank one sets an empty credential, which is not masked.
        LOG.info("set config {} to {}", key,
                maskIfSensitive(field.getAnnotation(ConfField.class), parsedConfigValue.confVal));
    }

    private static void appendPersistedProperties(String key, ConfField anno, String value, String userIdentity)
            throws IOException {
        Properties props = new Properties();
        Path path = Paths.get(configPath);
        List<String> lines = Files.readAllLines(path);
        try (BufferedReader reader = new BufferedReader(new FileReader(configPath))) {
            props.load(reader);
        }

        String oldValue = props.getProperty(key);
        // Only the comment is masked: the key = value line below must keep the real value to be loaded on restart,
        // but the comments pile up, and would otherwise keep every old credential in the file.
        String comment;
        if (StringUtils.isEmpty(oldValue)) {
            comment = String.format("# The user %s added %s=%s at %s", userIdentity, key, maskIfSensitive(anno, value),
                    LocalDateTime.now().format(DateUtils.DATE_TIME_FORMATTER_UNIX));
        } else {
            comment = String.format("# The user %s changed %s to %s at %s", userIdentity,
                    maskIfSensitive(anno, oldValue), maskIfSensitive(anno, value),
                    LocalDateTime.now().format(DateUtils.DATE_TIME_FORMATTER_UNIX));
        }

        boolean keyExists = false;
        // Keep the original configuration file format
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(configPath))) {
            for (String s : lines) {
                String line = s.trim();

                // Compatible with key=value & key = value
                if (line.matches("^" + key + "\\s*=\\s*.*$")) {
                    keyExists = true;
                    writer.write(comment);
                    writer.newLine();
                    writer.write(key + " = " + value);
                    writer.newLine();
                    continue;
                }

                writer.write(s);
                writer.newLine();
            }

            if (!keyExists) {
                writer.newLine();
                writer.write(comment);
                writer.newLine();
                writer.write(key + " = " + value);
                writer.newLine();
            }
        }
    }

    private static boolean isAliasesMatch(PatternMatcher matcher, String[] aliases) {
        if (matcher == null) {
            return true;
        }

        for (String aliasName : aliases) {
            if (matcher.match(aliasName)) {
                return true;
            }
        }

        return false;
    }

    public static synchronized List<List<String>> getConfigInfo(PatternMatcher matcher) throws InvalidConfException {
        List<List<String>> configs = Lists.newArrayList();
        Field[] fields = configFields;
        for (Field f : fields) {
            List<String> config = Lists.newArrayList();
            ConfField anno = f.getAnnotation(ConfField.class);
            if (anno == null) {
                continue;
            }

            String confKey = f.getName();
            // If the alias match here, we also show the config
            if (matcher != null && !matcher.match(confKey) && !isAliasesMatch(matcher, anno.aliases())) {
                continue;
            }
            String confVal;
            try {
                if (f.getType().isArray()) {
                    switch (f.getType().getSimpleName()) {
                        case "short[]":
                            confVal = Arrays.toString((short[]) f.get(null));
                            break;
                        case "int[]":
                            confVal = Arrays.toString((int[]) f.get(null));
                            break;
                        case "long[]":
                            confVal = Arrays.toString((long[]) f.get(null));
                            break;
                        case "double[]":
                            confVal = Arrays.toString((double[]) f.get(null));
                            break;
                        case "boolean[]":
                            confVal = Arrays.toString((boolean[]) f.get(null));
                            break;
                        case "String[]":
                            confVal = Arrays.toString((String[]) f.get(null));
                            break;
                        default:
                            throw new InvalidConfException("Unknown type: " + f.getType().getSimpleName());
                    }
                } else {
                    confVal = String.valueOf(f.get(null));
                }
            } catch (IllegalArgumentException | IllegalAccessException e) {
                throw new InvalidConfException("Failed to get config '" + confKey + "'. err: " + e.getMessage());
            }

            config.add(confKey);
            config.add(Arrays.toString(anno.aliases()));
            config.add(Strings.nullToEmpty(maskIfSensitive(anno, confVal)));
            config.add(f.getType().getSimpleName());
            config.add(String.valueOf(anno.mutable()));
            config.add(anno.comment());
            configs.add(config);
        }

        return configs;
    }

    public static synchronized void setConfig(AdminSetConfigStmt stmt) throws DdlException {
        String user = ConnectContext.get().getCurrentUserIdentity().getUser();
        setFrontendConfig(stmt.getConfig().getMap(), stmt.isPersistent(), user);
        List<Frontend> allFrontends = GlobalStateMgr.getCurrentState().getNodeMgr().getFrontends(null);
        int timeout = ConnectContext.get().getExecTimeout() * 1000 + Config.thrift_rpc_timeout_ms;
        StringBuilder errMsg = new StringBuilder();
        for (Frontend fe : allFrontends) {
            if (!fe.isAlive()
                    || fe.getHost().equals(GlobalStateMgr.getCurrentState().getNodeMgr().getSelfNode().first)) {
                continue;
            }
            errMsg.append(callFrontNodeSetConfig(stmt, fe, timeout, errMsg));
        }
        if (!errMsg.isEmpty()) {
            ErrorReport.reportDdlException(ErrorCode.ERROR_SET_CONFIG_FAILED, errMsg.toString());
        }
    }

    private static synchronized StringBuilder callFrontNodeSetConfig(AdminSetConfigStmt stmt, Frontend fe, int timeout,
                                                                     StringBuilder errMsg) {
        TSetConfigRequest request = new TSetConfigRequest();
        request.setKeys(Lists.newArrayList(stmt.getConfig().getKey()));
        request.setValues(Lists.newArrayList(stmt.getConfig().getValue()));
        request.setIs_persistent(stmt.isPersistent());
        request.setUser_identity(ConnectContext.get().getCurrentUserIdentity().getUser());
        try {
            TSetConfigResponse response = ThriftRPCRequestExecutor.call(
                    ThriftConnectionPool.frontendPool,
                    new TNetworkAddress(fe.getHost(), fe.getRpcPort()),
                    timeout,
                    client -> client.setConfig(request));
            TStatus status = response.getStatus();
            if (status.getStatus_code() != TStatusCode.OK) {
                errMsg.append("set config for fe[").append(fe.getHost()).append("] failed: ");
                if (status.getError_msgs() != null && status.getError_msgs().size() > 0) {
                    errMsg.append(String.join(",", status.getError_msgs()));
                }
                errMsg.append(";");
            }
        } catch (Exception e) {
            LOG.warn("set remote fe: {} config failed", fe.getHost(), e);
            errMsg.append("set config for fe[").append(fe.getHost()).append("] failed: ").append(e.getMessage());
        }
        return errMsg;
    }

    public static synchronized void setFrontendConfig(Map<String, String> configs, boolean isPersisted, String userIdentity)
            throws InvalidConfException {
        for (Map.Entry<String, String> entry : configs.entrySet()) {
            ConfigBase.setMutableConfig(entry.getKey(), entry.getValue(), isPersisted, userIdentity);
        }
    }
}
