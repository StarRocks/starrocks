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

package com.starrocks.sql.parser;

import com.starrocks.qe.SessionVariable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

public class SqlParserLogRedactionTest {
    private static class Capture extends AbstractAppender {
        private final List<String> messages = new ArrayList<>();

        Capture() {
            super("sql-parser-log-redaction", null, null, true, Property.EMPTY_ARRAY);
        }

        @Override
        public void append(LogEvent event) {
            messages.add(event.getMessage().getFormattedMessage());
        }
    }

    @Test
    public void testFailedSqlIsLoggedWithoutCredentials() {
        SessionVariable session = new SessionVariable();
        session.setSqlDialect("trino");
        String sql = "select * from files('path' = 's3://b/a.parquet', 'format' = 'parquet', " +
                "'aws.s3.access_key' = 'MYACCESSKEY', 'aws.s3.secret_key' = 'MYSECRETKEY') whree 1 = 1";

        Logger logger = (Logger) LogManager.getLogger(SqlParser.class);
        Capture capture = new Capture();
        capture.start();
        logger.addAppender(capture);
        try {
            Assertions.assertThrows(Exception.class, () -> SqlParser.parse(sql, session));
        } finally {
            logger.removeAppender(capture);
            capture.stop();
        }

        String logged = String.join("\n", capture.messages);
        Assertions.assertTrue(logged.contains("s3://b/a.parquet"), logged);
        Assertions.assertFalse(logged.contains("MYSECRETKEY"), logged);
        Assertions.assertFalse(logged.contains("MYACCESSKEY"), logged);
    }
}
