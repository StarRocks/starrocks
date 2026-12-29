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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.TableProperty;
import com.starrocks.common.util.CredentialMask;
import com.starrocks.common.util.PropertyAnalyzer;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

public class ConfigTest {
    private final Config config = new Config();

    private static class ConfigForTest extends ConfigBase {
        @ConfField(mutable = true, aliases = {"schedule_slot_num_per_path", "schedule_slot_num_per_path_only_for_test"})
        public static int tablet_sched_slot_num_per_path = 2;
    }

    @BeforeEach
    public void setUp() throws Exception {
        URL resource = getClass().getClassLoader().getResource("conf/config_test.properties");
        assert resource != null;
        config.init(Paths.get(resource.toURI()).toFile().getAbsolutePath());
    }

    @Test
    public void testGetConfigFromPropertyFile() throws DdlException {
        PatternMatcher matcher = PatternMatcher.createMysqlPattern("tablet_sched_slot_num_per_path", false);
        List<List<String>> configs = Config.getConfigInfo(matcher);
        Assertions.assertEquals("3", configs.get(0).get(2));
    }

    @Test
    public void testConfigGetCompatibleWithOldName() throws Exception {
        URL resource = getClass().getClassLoader().getResource("conf/config_test2.properties");
        assert resource != null;
        config.init(Paths.get(resource.toURI()).toFile().getAbsolutePath());
        PatternMatcher matcher = PatternMatcher.createMysqlPattern("schedule_slot_num_per_path", false);
        List<List<String>> configs = Config.getConfigInfo(matcher);
        Assertions.assertEquals(1, configs.size());
        Assertions.assertEquals("3", configs.get(0).get(2));
        Assertions.assertEquals(3, Config.tablet_sched_slot_num_per_path);
        Assertions.assertEquals("tablet_sched_slot_num_per_path", configs.get(0).get(0));
        Assertions.assertTrue(configs.get(0).get(1).contains("schedule_slot_num_per_path"));
    }

    @Test
    public void testMultiAlias() throws Exception {
        ConfigForTest configForTest = new ConfigForTest();
        URL resource = getClass().getClassLoader().getResource("conf/config_test3.properties");
        assert resource != null;
        configForTest.init(Paths.get(resource.toURI()).toFile().getAbsolutePath());
        PatternMatcher matcher = PatternMatcher.createMysqlPattern("schedule_slot_num_per_path_only_for_test", false);
        List<List<String>> configs = ConfigForTest.getConfigInfo(matcher);
        Assertions.assertEquals(1, configs.size());
        Assertions.assertEquals("5", configs.get(0).get(2));
        Assertions.assertEquals(5, ConfigForTest.tablet_sched_slot_num_per_path);
        Assertions.assertTrue(configs.get(0).get(1).contains("schedule_slot_num_per_path_only_for_test"));
    }

    @Test
    public void testConfigSetCompatibleWithOldName() throws Exception {
        Config.setMutableConfig("schedule_slot_num_per_path", "4", false, "");
        PatternMatcher matcher = PatternMatcher.createMysqlPattern("schedule_slot_num_per_path", false);
        List<List<String>> configs = Config.getConfigInfo(matcher);
        Assertions.assertEquals("4", configs.get(0).get(2));
        Assertions.assertEquals(4, Config.tablet_sched_slot_num_per_path);
    }

    @Test
    public void testExternalTableInvalidateTimeoutKeepsTheConnectorNames() throws Exception {
        // The per-connector names this config replaced still set it, and SHOW FRONTEND CONFIG still finds it by them
        int original = Config.external_table_commit_invalidate_other_fe_timeout_ms;
        try {
            int value = 1000;
            for (String oldName : List.of("iceberg_commit_invalidate_other_fe_timeout_ms",
                    "hive_commit_invalidate_other_fe_timeout_ms", "paimon_commit_invalidate_other_fe_timeout_ms")) {
                value++;
                Config.setMutableConfig(oldName, String.valueOf(value), false, "");
                Assertions.assertEquals(value, Config.external_table_commit_invalidate_other_fe_timeout_ms, oldName);
                List<List<String>> configs = Config.getConfigInfo(PatternMatcher.createMysqlPattern(oldName, false));
                Assertions.assertEquals(1, configs.size(), oldName);
                Assertions.assertEquals("external_table_commit_invalidate_other_fe_timeout_ms", configs.get(0).get(0));
                Assertions.assertEquals(String.valueOf(value), configs.get(0).get(2));
            }
        } finally {
            Config.external_table_commit_invalidate_other_fe_timeout_ms = original;
        }
    }

    @Test
    public void testConfigPersistedThroughAnAliasSurvivesRestart(@TempDir Path tempDir) throws Exception {
        // Persisted WITH PERSISTENT through any of its names, the last value set is the one loaded on restart, also
        // when fe.conf already has another of its names with another value
        Path confFile = tempDir.resolve("fe.conf");
        Files.writeString(confFile, "iceberg_commit_invalidate_other_fe_timeout_ms = 0\n");
        Field configPathField = ConfigBase.class.getDeclaredField("configPath");
        Field isPersistedField = ConfigBase.class.getDeclaredField("isPersisted");
        configPathField.setAccessible(true);
        isPersistedField.setAccessible(true);
        String oldConfigPath = (String) configPathField.get(null);
        boolean oldIsPersisted = isPersistedField.getBoolean(null);
        int original = Config.external_table_commit_invalidate_other_fe_timeout_ms;
        try {
            config.init(confFile.toString());
            Assertions.assertEquals(0, Config.external_table_commit_invalidate_other_fe_timeout_ms);
            // Enable persistence for this temporary file even when CI runs in a container.
            isPersistedField.setBoolean(null, true);
            int value = 1000;
            for (String name : List.of("hive_commit_invalidate_other_fe_timeout_ms",
                    "paimon_commit_invalidate_other_fe_timeout_ms", "iceberg_commit_invalidate_other_fe_timeout_ms",
                    "external_table_commit_invalidate_other_fe_timeout_ms")) {
                value++;
                Config.setMutableConfig(name, String.valueOf(value), true, "root");
                // A restart: the default, then what fe.conf says
                Config.external_table_commit_invalidate_other_fe_timeout_ms = 3000;
                config.init(confFile.toString());
                Assertions.assertEquals(value, Config.external_table_commit_invalidate_other_fe_timeout_ms, name);
            }
        } finally {
            configPathField.set(null, oldConfigPath);
            isPersistedField.setBoolean(null, oldIsPersisted);
            Config.external_table_commit_invalidate_other_fe_timeout_ms = original;
        }
    }

    @Test
    public void testMutableConfig() throws Exception {
        // Skip test if persistence is not available (container environments)
        Assumptions.assumeTrue(ConfigBase.isIsPersisted(),
                "Skipping persistence test - not available in container environment");

        PatternMatcher matcher = PatternMatcher.createMysqlPattern("adaptive_choose_instances_threshold", false);
        List<List<String>> configs = Config.getConfigInfo(matcher);
        Assertions.assertEquals("99", configs.get(0).get(2));

        PatternMatcher matcher2 = PatternMatcher.createMysqlPattern("agent_task_resend_wait_time_ms", false);
        List<List<String>> configs2 = Config.getConfigInfo(matcher2);
        Assertions.assertEquals("998", configs2.get(0).get(2));

        Config.setMutableConfig("adaptive_choose_instances_threshold", "98", true, "root");
        configs = Config.getConfigInfo(matcher);
        Assertions.assertEquals("98", configs.get(0).get(2));
        Assertions.assertEquals(98, Config.adaptive_choose_instances_threshold);

        Config.setMutableConfig("agent_task_resend_wait_time_ms", "999", true, "root");
        configs2 = Config.getConfigInfo(matcher2);
        Assertions.assertEquals("999", configs2.get(0).get(2));
        Assertions.assertEquals(999, Config.agent_task_resend_wait_time_ms);
        // Write config twice
        Config.setMutableConfig("agent_task_resend_wait_time_ms", "1000", true, "root");
        configs2 = Config.getConfigInfo(matcher2);
        Assertions.assertEquals("1000", configs2.get(0).get(2));
        Assertions.assertEquals(1000, Config.agent_task_resend_wait_time_ms);

        // Reload from file
        URL resource = getClass().getClassLoader().getResource("conf/config_test.properties");
        config.init(Paths.get(resource.toURI()).toFile().getAbsolutePath());
        configs = Config.getConfigInfo(matcher);
        configs2 = Config.getConfigInfo(matcher2);
        Assertions.assertEquals("98", configs.get(0).get(2));
        Assertions.assertEquals("1000", configs2.get(0).get(2));
        Assertions.assertEquals(98, Config.adaptive_choose_instances_threshold);
        Assertions.assertEquals(1000, Config.agent_task_resend_wait_time_ms);
    }

    @Test
    public void testEmptyLakeCompactionAdmissionModeSurvivesRestart(@TempDir Path tempDir) throws Exception {
        String key = "lake_compaction_admission_mode";
        Path confFile = tempDir.resolve("fe.conf");
        Files.createFile(confFile);
        Field configPathField = ConfigBase.class.getDeclaredField("configPath");
        Field isPersistedField = ConfigBase.class.getDeclaredField("isPersisted");
        configPathField.setAccessible(true);
        isPersistedField.setAccessible(true);
        String oldConfigPath = (String) configPathField.get(null);
        boolean oldIsPersisted = isPersistedField.getBoolean(null);
        String oldMode = Config.lake_compaction_admission_mode;
        try {
            Config.lake_compaction_admission_mode = "NORMAL";
            config.init(confFile.toString());
            Assertions.assertEquals("NORMAL", Config.lake_compaction_admission_mode);

            // Enable persistence for this temporary file even when CI runs in a container.
            isPersistedField.setBoolean(null, true);
            Config.setMutableConfig(key, "   ", true, "root");
            Assertions.assertEquals("", Config.lake_compaction_admission_mode);

            // Start from the same default as a new FE before loading the persisted property.
            Config.lake_compaction_admission_mode = "NORMAL";
            config.init(confFile.toString());
            Assertions.assertEquals("", Config.lake_compaction_admission_mode);
        } finally {
            configPathField.set(null, oldConfigPath);
            isPersistedField.setBoolean(null, oldIsPersisted);
            Config.lake_compaction_admission_mode = oldMode;
        }
    }

    @Test
    public void testDisableStoreConfig() throws Exception {
        Config.setMutableConfig("adaptive_choose_instances_threshold", "98", false, "");
        PatternMatcher matcher = PatternMatcher.createMysqlPattern("adaptive_choose_instances_threshold", false);
        List<List<String>>  configs = Config.getConfigInfo(matcher);
        Assertions.assertEquals("98", configs.get(0).get(2));
        Assertions.assertEquals(98, Config.adaptive_choose_instances_threshold);

        // Reload from file
        URL resource = getClass().getClassLoader().getResource("conf/config_test.properties");
        config.init(Paths.get(resource.toURI()).toFile().getAbsolutePath());
        configs = Config.getConfigInfo(matcher);
        Assertions.assertEquals("99", configs.get(0).get(2));
        Assertions.assertEquals(99, Config.adaptive_choose_instances_threshold);
    }

    private static class ConfigForArray extends ConfigBase {

        @ConfField(mutable = true)
        public static short[] prop_array_short = new short[] {1, 1};
        @ConfField(mutable = true)
        public static int[] prop_array_int = new int[] {2, 2};
        @ConfField(mutable = true)
        public static long[] prop_array_long = new long[] {3L, 3L};
        @ConfField(mutable = true)
        public static double[] prop_array_double = new double[] {1.1, 1.1};
        @ConfField(mutable = true)
        public static String[] prop_array_string = new String[] {"1", "2"};
    }

    @Test
    public void testConfigArray() throws Exception {
        ConfigForArray configForArray = new ConfigForArray();
        URL resource = getClass().getClassLoader().getResource("conf/config_test3.properties");
        assert resource != null;
        configForArray.init(Paths.get(resource.toURI()).toFile().getAbsolutePath());
        List<List<String>> configs = ConfigForArray.getConfigInfo(null);
        Assertions.assertEquals("[1, 1]", configs.get(0).get(2));
        Assertions.assertEquals("short[]", configs.get(0).get(3));
        Assertions.assertEquals("[2, 2]", configs.get(1).get(2));
        Assertions.assertEquals("int[]", configs.get(1).get(3));
        Assertions.assertEquals("[3, 3]", configs.get(2).get(2));
        Assertions.assertEquals("long[]", configs.get(2).get(3));
        Assertions.assertEquals("[1.1, 1.1]", configs.get(3).get(2));
        Assertions.assertEquals("double[]", configs.get(3).get(3));
        Assertions.assertEquals("[1, 2]", configs.get(4).get(2));
        Assertions.assertEquals("String[]", configs.get(4).get(3));

        // check set an empty array works
        ConfigForArray.setConfigField(ConfigForArray.getAllMutableConfigs().get("prop_array_long"), "");
        configs = ConfigForArray.getConfigInfo(null);
        Assertions.assertEquals("[]", configs.get(2).get(2));
    }

    private static class ConfigForArrayDump extends ConfigBase {
        @ConfField
        public static short[] dump_array_short = new short[] {1, 2};
        @ConfField
        public static int[] dump_array_int = new int[] {3, 4};
        @ConfField
        public static long[] dump_array_long = new long[] {5L, 6L};
        @ConfField
        public static double[] dump_array_double = new double[] {1.5, 2.5};
        @ConfField
        public static boolean[] dump_array_boolean = new boolean[] {true, false};
        @ConfField
        public static String[] dump_array_string = new String[] {"a", "b"};
        @ConfField(sensitive = true)
        public static String[] dump_array_secret = new String[] {"s1", "s2"};
    }

    @Test
    public void testDumpArrayConfig() throws Exception {
        ConfigForArrayDump configForArrayDump = new ConfigForArrayDump();
        URL resource = getClass().getClassLoader().getResource("conf/config_test3.properties");
        assert resource != null;
        configForArrayDump.init(Paths.get(resource.toURI()).toFile().getAbsolutePath());

        Map<String, String> dumped = ConfigForArrayDump.dump();
        Assertions.assertEquals("[1, 2]", dumped.get("dump_array_short"));
        Assertions.assertEquals("[3, 4]", dumped.get("dump_array_int"));
        Assertions.assertEquals("[5, 6]", dumped.get("dump_array_long"));
        Assertions.assertEquals("[1.5, 2.5]", dumped.get("dump_array_double"));
        Assertions.assertEquals("[true, false]", dumped.get("dump_array_boolean"));
        Assertions.assertEquals("[a, b]", dumped.get("dump_array_string"));
        Assertions.assertEquals(CredentialMask.LONG, dumped.get("dump_array_secret"));
    }

    private static class ConfigForSensitive extends ConfigBase {
        @ConfField(sensitive = true)
        public static String prop_secret = "wJalrXUtnFEMI/K7MDENG";
        @ConfField(sensitive = true)
        public static String prop_unset_secret = "";
        @ConfField
        public static String prop_endpoint = "http://127.0.0.1:9000";
    }

    @Test
    public void testSensitiveConfigIsMasked() throws Exception {
        ConfigForSensitive configForSensitive = new ConfigForSensitive();
        URL resource = getClass().getClassLoader().getResource("conf/config_test3.properties");
        assert resource != null;
        configForSensitive.init(Paths.get(resource.toURI()).toFile().getAbsolutePath());

        // ADMIN SHOW FRONTEND CONFIG
        Map<String, String> shown = Maps.newHashMap();
        for (List<String> row : ConfigForSensitive.getConfigInfo(null)) {
            shown.put(row.get(0), row.get(2));
        }
        Assertions.assertEquals(CredentialMask.LONG, shown.get("prop_secret"));
        // An unset credential stays empty, so it is still visible that none is configured.
        Assertions.assertEquals("", shown.get("prop_unset_secret"));
        Assertions.assertEquals("http://127.0.0.1:9000", shown.get("prop_endpoint"));

        // The /variable page
        Map<String, String> dumped = ConfigForSensitive.dump();
        Assertions.assertEquals(CredentialMask.LONG, dumped.get("prop_secret"));
        Assertions.assertEquals("", dumped.get("prop_unset_secret"));
        Assertions.assertEquals("http://127.0.0.1:9000", dumped.get("prop_endpoint"));

        // Only what is reported is masked; the config itself keeps the real value.
        Assertions.assertEquals("wJalrXUtnFEMI/K7MDENG", ConfigForSensitive.prop_secret);
    }

    // Collects the messages logged to the loggers it is added to.
    private static class MessageCollector extends AbstractAppender {
        private final List<String> messages = new CopyOnWriteArrayList<>();

        MessageCollector() {
            super("config-test-message-collector", null, null);
        }

        @Override
        public void append(LogEvent event) {
            messages.add(event.getMessage().getFormattedMessage());
        }
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    // The messages ConfigBase logs at INFO while running body.
    private static List<String> captureConfigBaseLogs(ThrowingRunnable body) throws Exception {
        MessageCollector collector = new MessageCollector();
        Logger logger = (Logger) LogManager.getLogger(ConfigBase.class);
        Level level = logger.getLevel();
        collector.start();
        logger.addAppender(collector);
        logger.setLevel(Level.INFO);
        try {
            body.run();
        } finally {
            logger.setLevel(level);
            logger.removeAppender(collector);
            collector.stop();
        }
        return collector.messages;
    }

    @Test
    public void testSetSensitiveConfigKeepsValueOutOfLog() throws Exception {
        String key = "authentication_ldap_simple_bind_root_pwd";
        int threshold = Config.adaptive_choose_instances_threshold;
        List<String> messages;
        try {
            messages = captureConfigBaseLogs(() -> {
                Config.setMutableConfig(key, "FakeLdapPwd1", false, "");
                Assertions.assertEquals("FakeLdapPwd1", Config.authentication_ldap_simple_bind_root_pwd);
                // A blank value sets an empty credential, so it is logged as empty rather than masked.
                Config.setMutableConfig(key, "   ", false, "");
                Assertions.assertEquals("", Config.authentication_ldap_simple_bind_root_pwd);
                Config.setMutableConfig("adaptive_choose_instances_threshold", " 97 ", false, "");
            });
        } finally {
            Config.authentication_ldap_simple_bind_root_pwd = "";
            Config.adaptive_choose_instances_threshold = threshold;
        }

        List<String> setConfigMessages = messages.stream().filter(m -> m.startsWith("set config ")).toList();
        Assertions.assertEquals(List.of("set config " + key + " to " + CredentialMask.LONG,
                "set config " + key + " to ",
                "set config adaptive_choose_instances_threshold to 97"), setConfigMessages);
    }

    @Test
    public void testSetSensitiveConfigKeepsValueOutOfPersistedComments(@TempDir Path tempDir) throws Exception {
        URL resource = getClass().getClassLoader().getResource("conf/config_test.properties");
        assert resource != null;
        Path confFile = tempDir.resolve("fe.conf");
        Files.copy(Paths.get(resource.toURI()), confFile);

        // Persist into the temp copy, also where persisting is off (in a container, as in CI), and restore both
        // statics afterwards: init() never turns isPersisted off again.
        Field configPathField = ConfigBase.class.getDeclaredField("configPath");
        Field isPersistedField = ConfigBase.class.getDeclaredField("isPersisted");
        configPathField.setAccessible(true);
        isPersistedField.setAccessible(true);
        String oldConfigPath = (String) configPathField.get(null);
        boolean oldIsPersisted = isPersistedField.getBoolean(null);
        int threshold = Config.adaptive_choose_instances_threshold;

        String key = "authentication_ldap_simple_bind_root_pwd";
        List<String> messages;
        try {
            configPathField.set(null, confFile.toString());
            isPersistedField.setBoolean(null, true);
            messages = captureConfigBaseLogs(() -> {
                Config.setMutableConfig(key, "FakeLdapPwd1", true, "root");
                Config.setMutableConfig(key, "FakeLdapPwd2", true, "root");
                Config.setMutableConfig("adaptive_choose_instances_threshold", "97", true, "root");
            });
        } finally {
            configPathField.set(null, oldConfigPath);
            isPersistedField.setBoolean(null, oldIsPersisted);
            Config.authentication_ldap_simple_bind_root_pwd = "";
            Config.adaptive_choose_instances_threshold = threshold;
        }
        Assertions.assertTrue(messages.stream().noneMatch(m -> m.contains("FakeLdapPwd")), messages.toString());

        // The comments are masked, the value itself is kept so that it is loaded on restart.
        List<String> lines = Files.readAllLines(confFile);
        Assertions.assertTrue(lines.stream().anyMatch(l -> l.startsWith(
                "# The user root added " + key + "=" + CredentialMask.LONG + " at ")), lines.toString());
        Assertions.assertTrue(lines.stream().anyMatch(l -> l.startsWith(
                "# The user root changed " + CredentialMask.LONG + " to " + CredentialMask.LONG + " at ")),
                lines.toString());
        Assertions.assertTrue(lines.contains(key + " = FakeLdapPwd2"), lines.toString());
        Assertions.assertEquals(1, lines.stream().filter(l -> l.contains("FakeLdapPwd")).count(), lines.toString());
        // Other values are still written as is.
        Assertions.assertTrue(lines.stream().anyMatch(l -> l.startsWith("# The user root changed ")
                && l.contains(" to 97 at ")), lines.toString());
    }

    @Test
    public void testMaskIfSensitiveByKey() throws Exception {
        Assertions.assertEquals(CredentialMask.LONG,
                ConfigBase.maskIfSensitive("authentication_ldap_simple_bind_root_pwd", "FakeLdapPwd"));
        // Any credential config is masked, mutable or not.
        Assertions.assertEquals(CredentialMask.LONG, ConfigBase.maskIfSensitive("aws_s3_secret_key", "FakeS3Secret"));
        Assertions.assertEquals("", ConfigBase.maskIfSensitive("aws_s3_secret_key", ""));
        Assertions.assertEquals("97", ConfigBase.maskIfSensitive("adaptive_choose_instances_threshold", "97"));
        Assertions.assertEquals("v", ConfigBase.maskIfSensitive("no_such_config", "v"));
    }

    private static class ConfigForSensitiveAlias extends ConfigBase {
        @ConfField(sensitive = true, aliases = {"old_prop_secret"})
        public static String prop_secret = "";
    }

    @Test
    public void testMaskIfSensitiveByAlias() throws Exception {
        ConfigForSensitiveAlias configForSensitiveAlias = new ConfigForSensitiveAlias();
        URL resource = getClass().getClassLoader().getResource("conf/config_test3.properties");
        assert resource != null;
        configForSensitiveAlias.init(Paths.get(resource.toURI()).toFile().getAbsolutePath());

        // A credential config is found by its alias as well as by its name.
        Assertions.assertEquals(CredentialMask.LONG, ConfigBase.maskIfSensitive("old_prop_secret", "FakeSecret"));
        Assertions.assertEquals(CredentialMask.LONG, ConfigBase.maskIfSensitive("prop_secret", "FakeSecret"));
        Assertions.assertEquals("", ConfigBase.maskIfSensitive("old_prop_secret", ""));
    }

    @Test
    public void testCredentialConfigsAreSensitive() throws Exception {
        String[] credentials = {
                "authentication_ldap_simple_ssl_conn_trust_store_pwd",
                "authentication_ldap_simple_bind_root_pwd",
                "auth_token",
                "default_master_key",
                "aws_s3_access_key",
                "aws_s3_secret_key",
                "azure_blob_shared_key",
                "azure_blob_sas_token",
                "azure_adls2_shared_key",
                "azure_adls2_sas_token",
                "azure_adls2_oauth2_client_secret",
                "gcp_gcs_service_account_email",
                "gcp_gcs_service_account_private_key_id",
                "gcp_gcs_service_account_private_key",
                "ssl_keystore_password",
                "ssl_key_password",
                "ssl_truststore_password",
                "oauth2_client_secret",
        };
        for (String name : credentials) {
            Assertions.assertTrue(Config.class.getField(name).getAnnotation(ConfigBase.ConfField.class).sensitive(), name);
        }
        Assertions.assertFalse(Config.class.getField("aws_s3_endpoint").getAnnotation(ConfigBase.ConfField.class).sensitive());
    }

    // =========================================================================
    // HTTP Request Security Configuration Tests
    // =========================================================================

    @Test
    void testHttpRequestAllowPrivateInAllowlist() throws Exception {
        // Valid values: "true", "false" (case insensitive)
        Config.setMutableConfig("http_request_allow_private_in_allowlist", "true", false, "");
        Assertions.assertTrue(Config.http_request_allow_private_in_allowlist);

        Config.setMutableConfig("http_request_allow_private_in_allowlist", "false", false, "");
        Assertions.assertFalse(Config.http_request_allow_private_in_allowlist);

        Config.setMutableConfig("http_request_allow_private_in_allowlist", "TRUE", false, "");
        Assertions.assertTrue(Config.http_request_allow_private_in_allowlist);

        Config.setMutableConfig("http_request_allow_private_in_allowlist", "FALSE", false, "");
        Assertions.assertFalse(Config.http_request_allow_private_in_allowlist);

        // Mixed case
        Config.setMutableConfig("http_request_allow_private_in_allowlist", "True", false, "");
        Assertions.assertTrue(Config.http_request_allow_private_in_allowlist);

        Config.setMutableConfig("http_request_allow_private_in_allowlist", "False", false, "");
        Assertions.assertFalse(Config.http_request_allow_private_in_allowlist);

        // Invalid value: should throw exception
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_allow_private_in_allowlist", "invalid", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_allow_private_in_allowlist", "yes", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_allow_private_in_allowlist", "1", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_allow_private_in_allowlist", "", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_allow_private_in_allowlist", "0", false, ""));
    }

    @Test
    void testHttpRequestSslVerificationRequired() throws Exception {
        // Valid values: "true", "false" (case insensitive)
        Config.setMutableConfig("http_request_ssl_verification_required", "true", false, "");
        Assertions.assertTrue(Config.http_request_ssl_verification_required);

        Config.setMutableConfig("http_request_ssl_verification_required", "false", false, "");
        Assertions.assertFalse(Config.http_request_ssl_verification_required);

        Config.setMutableConfig("http_request_ssl_verification_required", "True", false, "");
        Assertions.assertTrue(Config.http_request_ssl_verification_required);

        Config.setMutableConfig("http_request_ssl_verification_required", "FALSE", false, "");
        Assertions.assertFalse(Config.http_request_ssl_verification_required);

        // Invalid value: should throw exception
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ssl_verification_required", "yes", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ssl_verification_required", "no", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ssl_verification_required", "0", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ssl_verification_required", "1", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ssl_verification_required", "", false, ""));
    }

    @Test
    void testHttpRequestSecurityLevel() throws Exception {
        // Valid values: 1, 2, 3, 4
        for (int i = 1; i <= 4; i++) {
            Config.setMutableConfig("http_request_security_level", String.valueOf(i), false, "");
            Assertions.assertEquals(i, Config.http_request_security_level);
        }

        // Invalid values: 0, 5, negative, large numbers
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_security_level", "0", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_security_level", "5", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_security_level", "-1", false, ""));
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_security_level", "100", false, ""));
        // Non-integer should throw
        Assertions.assertThrows(Exception.class, () ->
                Config.setMutableConfig("http_request_security_level", "abc", false, ""));
    }

    @Test
    void testHttpRequestIpAllowlist() throws Exception {
        // Valid: single IPv4
        Config.setMutableConfig("http_request_ip_allowlist", "192.168.1.1", false, "");
        Assertions.assertEquals("192.168.1.1", Config.http_request_ip_allowlist);

        // Valid: multiple IPv4 addresses
        Config.setMutableConfig("http_request_ip_allowlist", "10.0.0.1, 172.16.0.1", false, "");
        Assertions.assertEquals("10.0.0.1, 172.16.0.1", Config.http_request_ip_allowlist);

        // Valid: empty string (clears the list)
        Config.setMutableConfig("http_request_ip_allowlist", "", false, "");
        Assertions.assertEquals("", Config.http_request_ip_allowlist);

        // Valid: boundary octets (0 and 255)
        Config.setMutableConfig("http_request_ip_allowlist", "0.0.0.0", false, "");
        Assertions.assertEquals("0.0.0.0", Config.http_request_ip_allowlist);
        Config.setMutableConfig("http_request_ip_allowlist", "255.255.255.255", false, "");
        Assertions.assertEquals("255.255.255.255", Config.http_request_ip_allowlist);

        // Valid: three IPs
        Config.setMutableConfig("http_request_ip_allowlist", "1.2.3.4, 5.6.7.8, 9.10.11.12", false, "");
        Assertions.assertEquals("1.2.3.4, 5.6.7.8, 9.10.11.12", Config.http_request_ip_allowlist);

        // Invalid: not an IP address
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ip_allowlist", "not-an-ip", false, ""));

        // Invalid: empty value between commas
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ip_allowlist", "192.168.1.1,,10.0.0.1", false, ""));

        // Invalid: hostname instead of IP
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ip_allowlist", "example.com", false, ""));

        // Invalid: octet > 255
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ip_allowlist", "256.1.1.1", false, ""));

        // Invalid: too many octets
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ip_allowlist", "1.2.3.4.5", false, ""));

        // Invalid: too few octets
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ip_allowlist", "1.2.3", false, ""));

        // Invalid: IPv6 address (only IPv4 supported in allowlist)
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_ip_allowlist", "::1", false, ""));
    }

    @Test
    void testHttpRequestHostAllowlistRegexp() throws Exception {
        // Valid: single regex pattern
        Config.setMutableConfig("http_request_host_allowlist_regexp", ".*\\.example\\.com", false, "");
        Assertions.assertEquals(".*\\.example\\.com", Config.http_request_host_allowlist_regexp);

        // Valid: multiple regex patterns
        Config.setMutableConfig("http_request_host_allowlist_regexp", "api\\..*,cdn\\..*", false, "");
        Assertions.assertEquals("api\\..*,cdn\\..*", Config.http_request_host_allowlist_regexp);

        // Valid: empty string (clears the list)
        Config.setMutableConfig("http_request_host_allowlist_regexp", "", false, "");
        Assertions.assertEquals("", Config.http_request_host_allowlist_regexp);

        // Valid: pattern with anchors
        Config.setMutableConfig("http_request_host_allowlist_regexp", "^api\\.example\\.com$", false, "");
        Assertions.assertEquals("^api\\.example\\.com$", Config.http_request_host_allowlist_regexp);

        // Valid: pattern with character classes
        Config.setMutableConfig("http_request_host_allowlist_regexp", "[a-z]+\\.example\\.com", false, "");
        Assertions.assertEquals("[a-z]+\\.example\\.com", Config.http_request_host_allowlist_regexp);

        // Valid: comma-separated with empty patterns (empty patterns are skipped)
        Config.setMutableConfig("http_request_host_allowlist_regexp", "api\\..*,,cdn\\..*", false, "");
        Assertions.assertEquals("api\\..*,,cdn\\..*", Config.http_request_host_allowlist_regexp);

        // Invalid: malformed regex (unclosed bracket)
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_host_allowlist_regexp", "[invalid", false, ""));

        // Invalid: malformed regex (unclosed parenthesis)
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_host_allowlist_regexp", "(unclosed", false, ""));

        // Invalid: malformed regex (dangling quantifier)
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_host_allowlist_regexp", "*invalid", false, ""));

        // Invalid: malformed regex (unbalanced braces)
        Assertions.assertThrows(DdlException.class, () ->
                Config.setMutableConfig("http_request_host_allowlist_regexp", "a{2", false, ""));
    }

    @Test
    public void testDefaultMvRefreshMode() throws Exception {
        String original = Config.default_mv_refresh_mode;
        try {
            for (String valid : List.of("pct", "PCT", "Pct", "incremental", "INCREMENTAL")) {
                Config.setMutableConfig("default_mv_refresh_mode", valid, false, "");
                Assertions.assertEquals(valid, Config.default_mv_refresh_mode);
            }

            // AUTO parses as an enum constant but is not selectable, matching the refresh_mode property.
            for (String invalid : List.of("auto", "AUTO", "incrementall", "hybrid", "", " ")) {
                Config.setMutableConfig("default_mv_refresh_mode", "pct", false, "");
                Assertions.assertThrows(DdlException.class, () ->
                        Config.setMutableConfig("default_mv_refresh_mode", invalid, false, ""));
                // A half-applied set would be as bad as no validation at all.
                Assertions.assertEquals("pct", Config.default_mv_refresh_mode);
            }
        } finally {
            Config.default_mv_refresh_mode = original;
        }
    }

    @Test
    public void testDefaultMvRefreshModeSurvivesTurkishLocale() throws Exception {
        String original = Config.default_mv_refresh_mode;
        Locale originalLocale = Locale.getDefault();
        try {
            // Turkish uppercases 'i' to 'İ', so a locale-sensitive toUpperCase() would turn the
            // accepted "incremental" into a name no enum constant has.
            Locale.setDefault(new Locale("tr", "TR"));
            Config.setMutableConfig("default_mv_refresh_mode", "incremental", false, "");

            MaterializedView mv = new MaterializedView();
            mv.setTableProperty(new TableProperty(Maps.newHashMap(ImmutableMap.of(
                    PropertyAnalyzer.PROPERTIES_MV_REFRESH_MODE, "incremental"))).buildMVRefreshMode());
            Assertions.assertEquals(MaterializedView.RefreshMode.INCREMENTAL, mv.getRefreshMode());

            Assertions.assertEquals("incremental",
                    PropertyAnalyzer.analyzeRefreshMode(Maps.newHashMap(
                            ImmutableMap.of(PropertyAnalyzer.PROPERTIES_MV_REFRESH_MODE, "incremental"))));
        } finally {
            Locale.setDefault(originalLocale);
            Config.default_mv_refresh_mode = original;
        }
    }

    @Test
    public void testDefaultMvRefreshModeRejectedAtStartup() throws Exception {
        String original = Config.default_mv_refresh_mode;
        Path confFile = Files.createTempFile("fe_bad_refresh_mode", ".conf");
        try {
            Files.writeString(confFile, "default_mv_refresh_mode = incrementall\n");
            // ADMIN SET is not the only way in: a value persisted into fe.conf would otherwise
            // be re-applied on every restart, so the startup path must reject it as well.
            Assertions.assertThrows(InvalidConfException.class,
                    () -> new Config().init(confFile.toFile().getAbsolutePath()));
        } finally {
            Config.default_mv_refresh_mode = original;
            Files.deleteIfExists(confFile);
        }
    }
<<<<<<< HEAD
=======

    @Test
    public void testInitialRootPasswordConfig(@TempDir Path tempDir) throws Exception {
        String originalMode = Config.initial_root_password_mode;
        String originalHash = Config.initial_root_password_hash;
        Path confFile = tempDir.resolve("fe.conf");
        try {
            Files.writeString(confFile, "initial_root_password_mode = random\n");
            InvalidConfException e = Assertions.assertThrows(InvalidConfException.class,
                    () -> new Config().init(confFile.toString()));
            Assertions.assertTrue(e.getMessage().contains("must be one of empty, generate, or hash"), e.getMessage());

            String hash = "*6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9";
            Files.writeString(confFile, "initial_root_password_mode = hash\ninitial_root_password_hash = " + hash + "\n");
            new Config().init(confFile.toString());
            Assertions.assertEquals("hash", Config.initial_root_password_mode);
            Assertions.assertEquals(hash, Config.initial_root_password_hash);
            List<List<String>> shown =
                    Config.getConfigInfo(PatternMatcher.createMysqlPattern("initial_root_password_hash", false));
            Assertions.assertEquals(1, shown.size());
            Assertions.assertEquals(CredentialMask.LONG, shown.get(0).get(2));
        } finally {
            Config.initial_root_password_mode = originalMode;
            Config.initial_root_password_hash = originalHash;
        }
    }

    @Test
    public void testRegisterConfigHolder() throws Exception {
        Path conf = Files.createTempFile("fe", ".conf");
        try {
            Files.writeString(conf, "ext_holder_old_name = 9\next_holder_immutable = from_conf\n");
            config.init(conf.toString());

            ConfigBase.registerConfigHolder(ExtensionConfigForTest.class);
            // fe.conf values apply at registration, aliases included.
            Assertions.assertEquals(9, ExtensionConfigForTest.ext_holder_value);
            Assertions.assertEquals("from_conf", ExtensionConfigForTest.ext_holder_immutable);
            List<List<String>> shown = Config.getConfigInfo(PatternMatcher.createMysqlPattern("ext_holder%", false));
            Assertions.assertEquals(3, shown.size());

            // A sensitive config of the holder is masked by name and alias, like a core one.
            Assertions.assertEquals(CredentialMask.LONG, ConfigBase.maskIfSensitive("ext_holder_secret", "FakeSecret"));
            Assertions.assertEquals(CredentialMask.LONG,
                    ConfigBase.maskIfSensitive("ext_holder_old_secret", "FakeSecret"));
            Assertions.assertEquals("9", ConfigBase.maskIfSensitive("ext_holder_value", "9"));

            Config.setMutableConfig("ext_holder_value", "11", false, "");
            Assertions.assertEquals(11, ExtensionConfigForTest.ext_holder_value);
            Assertions.assertThrows(InvalidConfException.class,
                    () -> Config.setMutableConfig("ext_holder_immutable", "x", false, ""));

            // Registering again is a no-op: every GlobalStateMgr loads the extensions.
            ConfigBase.registerConfigHolder(ExtensionConfigForTest.class);
            Assertions.assertEquals(11, ExtensionConfigForTest.ext_holder_value);
            Assertions.assertEquals(3, Config.getConfigInfo(
                    PatternMatcher.createMysqlPattern("ext_holder%", false)).size());

            // An extension can neither shadow nor redefine a core config.
            Assertions.assertThrows(InvalidConfException.class,
                    () -> ConfigBase.registerConfigHolder(CollidingConfigForTest.class));
            Assertions.assertEquals(7, CollidingConfigForTest.tablet_sched_slot_num_per_path);
        } finally {
            Files.deleteIfExists(conf);
        }
    }

    @Test
    public void testRegisterConfigHolderWithEmptyValues(@TempDir Path tempDir) throws Exception {
        Path conf = tempDir.resolve("fe.conf");
        try {
            Files.writeString(conf, "ext_empty_value =\next_empty_old_name = ignored\next_empty_old_alias =\n"
                    + "ext_empty_legacy_value =\next_empty_legacy_alias = from_alias\n");
            config.init(conf.toString());

            ConfigBase.registerConfigHolder(EmptyConfigForTest.class);
            // An explicit empty value wins over an alias, and an empty alias is loaded too.
            Assertions.assertEquals("", EmptyConfigForTest.ext_empty_value);
            Assertions.assertEquals("", EmptyConfigForTest.ext_empty_alias_value);
            // Configs without acceptEmpty keep the existing alias fallback behavior.
            Assertions.assertEquals("from_alias", EmptyConfigForTest.ext_empty_legacy_value);
        } finally {
            EmptyConfigForTest.ext_empty_value = "default";
            EmptyConfigForTest.ext_empty_alias_value = "default";
            EmptyConfigForTest.ext_empty_legacy_value = "default";
        }
    }

    @Test
    public void testRegisterConfigHolderWithValidators() throws Exception {
        // A validator must name a config of its holder.
        Assertions.assertThrows(InvalidConfException.class, () -> ConfigBase.registerConfigHolder(
                UnvalidatedConfigForTest.class, Map.of("no_such_config", NON_NEGATIVE)));

        Path conf = Files.createTempFile("fe", ".conf");
        try {
            Files.writeString(conf, "ext_rejected_value = -1\next_validated_value = 3\n");
            config.init(conf.toString());

            // A value from fe.conf goes through the validator when the holder registers.
            Assertions.assertThrows(InvalidConfException.class, () -> ConfigBase.registerConfigHolder(
                    RejectedConfigForTest.class, Map.of("ext_rejected_value", NON_NEGATIVE)));
            Assertions.assertEquals(1, RejectedConfigForTest.ext_rejected_value);

            ConfigBase.registerConfigHolder(ValidatedConfigForTest.class, Map.of("ext_validated_value", NON_NEGATIVE));
            Assertions.assertEquals(3, ValidatedConfigForTest.ext_validated_value);

            // So does ADMIN SET FRONTEND CONFIG, and a refused value leaves the config unchanged.
            Config.setMutableConfig("ext_validated_value", "5", false, "");
            Assertions.assertEquals(5, ValidatedConfigForTest.ext_validated_value);
            Assertions.assertThrows(InvalidConfException.class,
                    () -> Config.setMutableConfig("ext_validated_value", "-2", false, ""));
            Assertions.assertEquals(5, ValidatedConfigForTest.ext_validated_value);
        } finally {
            Files.deleteIfExists(conf);
        }
    }
>>>>>>> b8dd5ec0a5a... [Enhancement][RB-2944] Initialize the root password in FE at startup (#74869)
}
