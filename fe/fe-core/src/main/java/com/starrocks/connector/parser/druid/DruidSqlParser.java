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

package com.starrocks.connector.parser.druid;

import com.google.common.collect.Lists;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.CaseInsensitiveStream;
import com.starrocks.sql.parser.ErrorHandler;
import com.starrocks.sql.parser.ParsingException;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Instant;
import java.time.ZoneId;
import java.util.List;

public class DruidSqlParser {
    private static final Logger LOG = LogManager.getLogger(DruidSqlParser.class);

    public static List<StatementBase> parse(String originSql, long sqlMode, String sqlTimeZone) {
        List<String> splitSql = DruidSqlParserUtils.splitSQL(originSql);
        List<StatementBase> statements = Lists.newArrayList();
        if (splitSql.size() > 1) {
            throw new ParsingException("Druid dialect does not support multi statement");
        }
        String sql = splitSql.get(0);
        DruidParser.SqlStatementsContext sqlStatements = parserStatementsContext(sql, sqlMode);
        AstBuilder astBuilder = new AstBuilder(sqlMode, normalizeTimeZone(sqlTimeZone));
        StatementBase statement = (StatementBase) astBuilder.visitSingleStatement(sqlStatements.singleStatement(0));
        statements.add(statement);
        return statements;
    }

    /**
     * The Druid dialect rewrites {@code __time} with a fixed offset (for example {@code +08:00}).
     * A named session time zone such as {@code Asia/Shanghai} must be converted to the offset in
     * effect now, otherwise it would be concatenated into the date format string.
     */
    private static String normalizeTimeZone(String timeZone) {
        if (timeZone == null || timeZone.isEmpty()) {
            return DruidAstBuilderConstants.DEFAULT_SQL_TIME_ZONE;
        }
        if (timeZone.matches("[+-]\\d{2}:\\d{2}")) {
            return timeZone;
        }
        try {
            return ZoneId.of(timeZone).getRules().getOffset(Instant.now()).getId();
        } catch (Exception e) {
            LOG.warn("invalid time zone {}, fallback to {}", timeZone,
                    DruidAstBuilderConstants.DEFAULT_SQL_TIME_ZONE);
            return DruidAstBuilderConstants.DEFAULT_SQL_TIME_ZONE;
        }
    }

    private static DruidParser.SqlStatementsContext parserStatementsContext(String originSql, long sqlMode) {
        DruidParser.SqlStatementsContext sqlStatements;
        try {
            DruidLexer lexer = new DruidLexer(new CaseInsensitiveStream(CharStreams.fromString(originSql)));
            CommonTokenStream tokenStream = new CommonTokenStream(lexer);
            DruidParser parser = new DruidParser(tokenStream);
            parser.removeErrorListeners();
            parser.addErrorListener(new ErrorHandler());
            sqlStatements = parser.sqlStatements();
        } catch (ParsingException ex) {
            LOG.error("druid parse sql error, sql={}, sqlMode={}, ", originSql, sqlMode, ex);
            throw ex;
        }
        return sqlStatements;
    }
}
