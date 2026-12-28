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

package com.starrocks.jdbcbridge;

import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.RollingFileAppender;
import org.apache.logging.log4j.core.appender.rolling.DefaultRolloverStrategy;
import org.apache.logging.log4j.core.appender.rolling.action.DeleteAction;
import org.apache.logging.log4j.core.config.ConfigurationSource;
import org.apache.logging.log4j.core.config.properties.PropertiesConfiguration;
import org.apache.logging.log4j.core.config.properties.PropertiesConfigurationBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestJniLog4j2Config {
    @TempDir
    Path tempDir;

    @Test
    void testJniLogRetentionViaSymlinkAndIgnoreNonArchiveDir() throws Exception {
        Path confPath = resolveLog4j2Properties();
        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(confPath)) {
            props.load(in);
        }

        assertEquals("${log_dir}/jni.INFO.log", props.getProperty("appender.rolling.fileName"));
        assertEquals("${log_dir}/jni.INFO.log.%d{yyyyMMdd}", props.getProperty("appender.rolling.filePattern"));
        assertEquals("${log_dir}", props.getProperty("appender.rolling.strategy.delete.basePath"));
        assertEquals("true", props.getProperty("appender.rolling.strategy.delete.followLinks"));

        Path realLogDir = Files.createDirectories(tempDir.resolve("real-log"));
        Path symlinkLogDir = Files.createSymbolicLink(tempDir.resolve("log"), realLogDir);

        Instant now = Instant.now();
        for (int i = 1; i <= 10; i++) {
            Path archive = realLogDir.resolve(String.format("jni.INFO.log.202612%02d", 14 + i));
            Files.writeString(archive, "archive-" + i + "\n");
            Files.setLastModifiedTime(archive, FileTime.from(now.minus(11 - i, ChronoUnit.HOURS)));
        }
        Path expiredArchive = realLogDir.resolve("jni.INFO.log.20261201");
        Files.writeString(expiredArchive, "expired\n");
        Files.setLastModifiedTime(expiredArchive, FileTime.from(now.minus(10, ChronoUnit.DAYS)));

        Path backupDir = Files.createDirectories(realLogDir.resolve("jni.INFO.log.backup"));
        Path backupFile = backupDir.resolve("keep.txt");
        Files.writeString(backupFile, "keep\n");
        Files.setLastModifiedTime(backupDir, FileTime.from(now.minus(10, ChronoUnit.DAYS)));

        props.setProperty("property.log_dir", symlinkLogDir.toString());

        LoggerContext ctx = new LoggerContext("TestJniLog4j2Config");
        PropertiesConfiguration config = new PropertiesConfigurationBuilder()
                .setConfigurationSource(ConfigurationSource.NULL_SOURCE)
                .setRootProperties(props)
                .setLoggerContext(ctx)
                .build();
        ctx.start(config);
        try {
            RollingFileAppender appender = config.getAppender("rollingFileAppender");
            assertNotNull(appender);
            DefaultRolloverStrategy strategy = assertInstanceOf(DefaultRolloverStrategy.class,
                    appender.getManager().getRolloverStrategy());
            assertEquals(1, strategy.getCustomActions().size());
            assertInstanceOf(DeleteAction.class, strategy.getCustomActions().get(0));

            ctx.getLogger(TestJniLog4j2Config.class.getName()).info("trigger jni log");
            appender.getManager().rollover();

            long deadline = System.currentTimeMillis() + 5000;
            while ((Files.exists(expiredArchive) || countArchives(realLogDir) > 7)
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }

            assertTrue(Files.exists(realLogDir.resolve("jni.INFO.log")));
            assertFalse(Files.exists(expiredArchive));
            assertTrue(Files.exists(backupFile));
            assertEquals(7, countArchives(realLogDir));
        } finally {
            ctx.stop();
        }
    }

    private static long countArchives(Path logDir) throws IOException {
        try (var stream = Files.list(logDir)) {
            return stream
                    .map(p -> p.getFileName().toString())
                    .filter(name -> name.matches("jni\\.INFO\\.log\\.\\d{8}(\\..*)?"))
                    .count();
        }
    }

    private static Path resolveLog4j2Properties() {
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve("conf/log4j2.properties");
            if (Files.exists(candidate)) {
                return candidate;
            }
            dir = dir.getParent();
        }
        throw new IllegalStateException("Could not locate conf/log4j2.properties");
    }
}
