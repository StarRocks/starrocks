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

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.catalog.Column;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.util.LogUtil;
import com.starrocks.connector.parser.trino.TrinoParserUtils;
import com.starrocks.connector.trino.TrinoParserUnsupportedException;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.GlobalVariable;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.analyzer.TypeDefAnalyzer;
import com.starrocks.sql.ast.DdlStmt;
import com.starrocks.sql.ast.ImportColumnsStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.PrepareStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.TypeDef;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.common.UnsupportedException;
import com.starrocks.type.ArrayType;
import com.starrocks.type.MapType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import io.trino.sql.parser.StatementSplitter;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.atn.LexerATNSimulator;
import org.antlr.v4.runtime.atn.ParserATNSimulator;
import org.antlr.v4.runtime.atn.PredictionContextCache;
import org.antlr.v4.runtime.atn.PredictionMode;
import org.antlr.v4.runtime.dfa.DFA;
import org.antlr.v4.runtime.misc.ParseCancellationException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.starrocks.sql.common.UnsupportedException.unsupportedException;
import static com.starrocks.sql.parser.AstBuilderUtils.createPos;
import static com.starrocks.sql.parser.AstBuilderUtils.getIdentifier;

public class SqlParser {
    private static final Logger LOG = LogManager.getLogger(SqlParser.class);
    private static final String EOF = "<EOF>";
    private static final int MIN_TOKEN_LIMIT = 100;
    private final AstBuilder.AstBuilderFactory astBuilderFactory;

    public SqlParser(AstBuilder.AstBuilderFactory astBuilderFactory) {
        this.astBuilderFactory = astBuilderFactory;
    }

    public static List<StatementBase> parse(String sql, SessionVariable sessionVariable) {
        try {
            if (sessionVariable.getSqlDialect().equalsIgnoreCase("trino")) {
                return parseWithTrinoDialect(sql, sessionVariable);
            } else {
                return parseWithStarRocksDialect(sql, sessionVariable);
            }
        } catch (OutOfMemoryError e) {
            LOG.warn("parser out of memory, sql is:" + LogUtil.desensitizeText(sql));
            throw e;
        }
    }

    private static List<StatementBase> parseWithTrinoDialect(String sql, SessionVariable sessionVariable) {
        List<StatementBase> statements = Lists.newArrayList();
        try {
            StatementSplitter splitter = new StatementSplitter(sql);
            for (int idx = 0; idx < splitter.getCompleteStatements().size(); ++idx) {
                StatementSplitter.Statement statement = splitter.getCompleteStatements().get(idx);
                StatementBase statementBase = TrinoParserUtils.toStatement(statement.statement(),
                        sessionVariable.getSqlMode());
                statementBase.setOrigStmt(new OriginStatement(sql, idx));
                statements.add(statementBase);
            }
            if (!splitter.getPartialStatement().isEmpty()) {
                StatementBase statement = TrinoParserUtils.toStatement(splitter.getPartialStatement(),
                        sessionVariable.getSqlMode());
                statement.setOrigStmt(new OriginStatement(sql, splitter.getCompleteStatements().size()));
                statements.add(statement);
            }
            if (ConnectContext.get() != null) {
                ConnectContext.get().setRelationAliasCaseInSensitive(true);
            }
        } catch (ParsingException e) {
            // In Trino parser AstBuilder, it could throw ParsingException for unexpected exception,
            // use StarRocks parser to parse now.
            LOG.warn("Trino parse sql [{}] error, cause by {}", LogUtil.desensitizeText(sql),
                    LogUtil.desensitizeToString(e));
            return rollbackStarRocksDialect(sql, sessionVariable, e);
        } catch (io.trino.sql.parser.ParsingException e) {
            // This sql does not use Trino syntax，use StarRocks parser to parse now.
            if (sql.toLowerCase().contains("select")) {
                LOG.warn("Trino parse sql [{}] error, cause by {}", LogUtil.desensitizeText(sql),
                        LogUtil.desensitizeToString(e));
            }
            return rollbackStarRocksDialect(sql, sessionVariable, e);
        } catch (TrinoParserUnsupportedException e) {
            // We only support Trino partial syntax now, and for Trino parser unsupported statement,
            // try to use StarRocks parser to parse
            return rollbackStarRocksDialect(sql, sessionVariable, e);
        } catch (UnsupportedException e) {
            // For unsupported statement, it can not be parsed by trino or StarRocks parser, both parser
            // can not support it now, we just throw the exception here to give user more information
            LOG.warn("Sql [{}] are not supported by trino parser, cause by {}", LogUtil.desensitizeText(sql),
                    LogUtil.desensitizeToString(e));
            throw e;
        }
        if (statements.isEmpty() || statements.stream().anyMatch(Objects::isNull)) {
            return parseWithStarRocksDialect(sql, sessionVariable, true);
        }
        return statements;
    }

    private static List<StatementBase> rollbackStarRocksDialect(String sql, SessionVariable sessionVariable,
                                                                RuntimeException exception) {
        if (ConnectContext.get() != null) {
            ConnectContext.get().setRelationAliasCaseInSensitive(false);
        }
        if (sessionVariable.isEnableDialectDowngrade()) {
            return tryParseWithStarRocksDialect(sql, sessionVariable, exception);
        }
        throw exception;
    }

    private static List<StatementBase> tryParseWithStarRocksDialect(String sql, SessionVariable sessionVariable,
                                                                    Exception trinoException) {
        try {
            return parseWithStarRocksDialect(sql, sessionVariable, true);
        } catch (Exception starRocksException) {
            LOG.warn("StarRocks parse sql [{}] error, cause by {}", LogUtil.desensitizeText(sql),
                    LogUtil.desensitizeToString(starRocksException));
            if (trinoException instanceof UnsupportedException) {
                throw unsupportedException(String.format("Trino parser parse sql error: [%s], " +
                        "and StarRocks parser also can not parse: [%s]", trinoException, starRocksException));
            } else {
                throw new StarRocksPlannerException(ErrorType.USER_ERROR,
                        String.format("Trino parser parse sql error: [%s], and StarRocks parser also can not parse: [%s]",
                                trinoException, starRocksException));
            }
        }
    }

    private static List<StatementBase> parseWithStarRocksDialect(String sql, SessionVariable sessionVariable) {
        return parseWithStarRocksDialect(sql, sessionVariable, false);
    }

    /**
     * @param trinoFallback the statements were written for a Trino session and the Trino parser rejected the batch,
     *                      so a statement that runs now keeps Trino integer division
     */
    private static List<StatementBase> parseWithStarRocksDialect(String sql, SessionVariable sessionVariable,
                                                                 boolean trinoFallback) {
        // The parse session carries the mode into every nested parse: hint expressions and quoted PREPARE bodies
        SessionVariable parseSession = trinoFallback ?
                withSqlMode(sessionVariable, sessionVariable.getSqlMode() | SqlModeHelper.MODE_TRINO_INTEGER_DIVISION) :
                sessionVariable;
        boolean trinoIntegerDivision =
                SqlModeHelper.check(parseSession.getSqlMode(), SqlModeHelper.MODE_TRINO_INTEGER_DIVISION);
        List<StatementBase> statements = Lists.newArrayList();
        Pair<ParserRuleContext, com.starrocks.sql.parser.StarRocksParser> pair =
                invokeParser(sql, sessionVariable, com.starrocks.sql.parser.StarRocksParser::sqlStatements);
        com.starrocks.sql.parser.StarRocksParser.SqlStatementsContext sqlStatementsContext =
                (com.starrocks.sql.parser.StarRocksParser.SqlStatementsContext) pair.first;
        List<com.starrocks.sql.parser.StarRocksParser.SingleStatementContext> singleStatementContexts =
                sqlStatementsContext.singleStatement();
        for (int idx = 0; idx < singleStatementContexts.size(); ++idx) {
            com.starrocks.sql.parser.StarRocksParser.SingleStatementContext context = singleStatementContexts.get(idx);
            AstBuilder astBuilder = createAstBuilder(pair.second, context, parseSession);
            StatementBase statement = (StatementBase) astBuilder.visitSingleStatement(context);
            if (trinoIntegerDivision && statement instanceof DdlStmt) {
                // DDL is StarRocks syntax that Trino lacks, so it keeps StarRocks division. This also keeps a view,
                // generated column or other definition it stores meaning the same when it is re-parsed later.
                astBuilder = createAstBuilder(pair.second, context, withSqlMode(parseSession,
                        parseSession.getSqlMode() & ~SqlModeHelper.MODE_TRINO_INTEGER_DIVISION));
                statement = (StatementBase) astBuilder.visitSingleStatement(context);
            }
            if (astBuilder.getParameters() != null && astBuilder.getParameters().size() != 0
                    && !(statement instanceof PrepareStmt)) {
                // for prepare stm1 from  '', here statement is inner statement
                statement = new PrepareStmt("", statement, astBuilder.getParameters());
            } else {
                statement.setOrigStmt(new OriginStatement(sql, idx));
            }
            statements.add(statement);
        }
        return statements;
    }

    private static AstBuilder createAstBuilder(com.starrocks.sql.parser.StarRocksParser parser,
                                               com.starrocks.sql.parser.StarRocksParser.SingleStatementContext context,
                                               SessionVariable sessionVariable) {
        // collect hint info
        HintCollector collector = new HintCollector((CommonTokenStream) parser.getTokenStream(), sessionVariable);
        collector.collect(context);
        return GlobalStateMgr.getCurrentState().getSqlParser().astBuilderFactory.create(
                sessionVariable.getSqlMode(),
                GlobalVariable.enableTableNameCaseInsensitive,
                collector.getContextWithHintMap());
    }

    private static SessionVariable withSqlMode(SessionVariable sessionVariable, long sqlMode) {
        SessionVariable copy = sessionVariable.clone();
        copy.setSqlMode(sqlMode);
        return copy;
    }

    public static Expr parseExpression(String expressionSql, SessionVariable sessionVariable) {
        ParserRuleContext expressionContext = invokeParser(expressionSql, sessionVariable,
                com.starrocks.sql.parser.StarRocksParser::expressionSingleton).first;
        return (Expr) GlobalStateMgr.getCurrentState().getSqlParser().astBuilderFactory
                .create(sessionVariable.getSqlMode(), GlobalVariable.enableTableNameCaseInsensitive, new IdentityHashMap<>())
                .visit(expressionContext);
    }

    /**
     * We need not only sqlMode but also other parameters to define the property of parser.
     * Please consider use {@link #parse(String, SessionVariable)}
     */
    @Deprecated
    public static List<StatementBase> parse(String originSql, long sqlMode) {
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setSqlMode(sqlMode);
        return parse(originSql, sessionVariable);
    }

    /**
     * Please use {@link #parse(String, SessionVariable)}
     */
    @Deprecated
    public static StatementBase parseFirstStatement(String originSql, long sqlMode) {
        return parse(originSql, sqlMode).get(0);
    }

    public static StatementBase parseSingleStatement(String originSql, long sqlMode) {
        List<StatementBase> statements = parse(originSql, sqlMode);
        if (statements.size() > 1) {
            throw new ParsingException("only single statement is supported");
        }
        return statements.get(0);
    }

    public static StatementBase parseOneWithStarRocksDialect(String originSql, SessionVariable sessionVariable) {
        return parseWithStarRocksDialect(originSql, sessionVariable).get(0);
    }

    /**
     * parse sql to expression, only supports new parser
     *
     * @param expressionSql expression sql
     * @param sqlMode       sqlMode
     * @return Expr
     */
    public static Expr parseSqlToExpr(String expressionSql, long sqlMode) {
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setSqlMode(sqlMode);
        ParserRuleContext expressionContext = invokeParser(expressionSql, sessionVariable,
                com.starrocks.sql.parser.StarRocksParser::expressionSingleton).first;
        return (Expr) GlobalStateMgr.getCurrentState().getSqlParser().astBuilderFactory
                .create(sqlMode, GlobalVariable.enableTableNameCaseInsensitive, new IdentityHashMap<>()).visit(expressionContext);
    }

    public static List<Expr> parseSqlToExprs(String expressions, SessionVariable sessionVariable) {
        com.starrocks.sql.parser.StarRocksParser.ExpressionListContext expressionListContext =
                (com.starrocks.sql.parser.StarRocksParser.ExpressionListContext)
                        invokeParser(expressions, sessionVariable,
                                com.starrocks.sql.parser.StarRocksParser::expressionList).first;
        AstBuilder astBuilder = GlobalStateMgr.getCurrentState().getSqlParser().astBuilderFactory
                .create(sessionVariable.getSqlMode(), GlobalVariable.enableTableNameCaseInsensitive, new IdentityHashMap<>());
        return expressionListContext.expression().stream()
                .map(e -> (Expr) astBuilder.visit(e))
                .collect(Collectors.toList());
    }

    public static ImportColumnsStmt parseImportColumns(String expressionSql, long sqlMode) {
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setSqlMode(sqlMode);
        ParserRuleContext importColumnsContext = invokeParser(expressionSql, sessionVariable,
                com.starrocks.sql.parser.StarRocksParser::importColumns).first;
        return (ImportColumnsStmt) GlobalStateMgr.getCurrentState().getSqlParser().astBuilderFactory
                .create(sqlMode, GlobalVariable.enableTableNameCaseInsensitive, new IdentityHashMap<>())
                .visit(importColumnsContext);
    }

    public static List<Column> parseFilesSchema(String schemaStr) {
        SessionVariable sv = ConnectContext.get() != null
                ? ConnectContext.get().getSessionVariable()
                : new SessionVariable();
        com.starrocks.sql.parser.StarRocksParser.FilesSchemaContext ctx =
                (com.starrocks.sql.parser.StarRocksParser.FilesSchemaContext)
                        invokeParser(schemaStr, sv,
                                com.starrocks.sql.parser.StarRocksParser::filesSchema).first;

        List<Column> cols = new ArrayList<>(ctx.filesSchemaColumn().size());
        Set<String> seenNames = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (com.starrocks.sql.parser.StarRocksParser.FilesSchemaColumnContext colCtx
                : ctx.filesSchemaColumn()) {
            String name = getIdentifier(colCtx.identifier()).getValue();
            if (!seenNames.add(name)) {
                throw new ParsingException(
                        "duplicate column in 'schema': " + name,
                        createPos(colCtx.identifier()));
            }
            Type type;
            try {
                type = TypeParser.getType(colCtx.type());
                // Mirror ColumnDefAnalyzer: bare CHAR/VARCHAR (no explicit length) defaults to length 1.
                if (type.isScalarType()) {
                    ScalarType st = (ScalarType) type;
                    if (st.getPrimitiveType().isStringType() && st.getLength() <= 0) {
                        st.setLength(1);
                    }
                }
                TypeDefAnalyzer.analyze(new TypeDef(type, createPos(colCtx.type())));
            } catch (SemanticException | IllegalArgumentException e) {
                throw new ParsingException(
                        String.format("invalid type for column '%s' in 'schema': %s", name, e.getMessage()),
                        createPos(colCtx.type()));
            }
            rejectMetricTypes(type, name, createPos(colCtx.type()));
            cols.add(new Column(name, type, /*isNullable=*/ true));
        }
        return cols;
    }

    private static void rejectMetricTypes(Type type, String columnName, NodePosition pos) {
        if (type.isHllType() || type.isBitmapType() || type.isPercentile()) {
            throw new ParsingException(
                    String.format(
                            "type %s is not supported in 'schema' for column '%s': "
                                    + "HLL/BITMAP/PERCENTILE have no representation in Parquet/ORC/Avro/CSV",
                            type.toSql(), columnName),
                    pos);
        }
        if (type instanceof ArrayType) {
            rejectMetricTypes(((ArrayType) type).getItemType(), columnName, pos);
        } else if (type instanceof MapType) {
            MapType mt = (MapType) type;
            rejectMetricTypes(mt.getKeyType(), columnName, pos);
            rejectMetricTypes(mt.getValueType(), columnName, pos);
        } else if (type instanceof StructType) {
            for (StructField f : ((StructType) type).getFields()) {
                rejectMetricTypes(f.getType(), columnName, pos);
            }
        }
    }

    private static Pair<ParserRuleContext, com.starrocks.sql.parser.StarRocksParser> invokeParser(
            String sql, SessionVariable sessionVariable,
            Function<com.starrocks.sql.parser.StarRocksParser, ParserRuleContext> parseFunction) {
        com.starrocks.sql.parser.StarRocksLexer lexer =
                new com.starrocks.sql.parser.StarRocksLexer(new CaseInsensitiveStream(CharStreams.fromString(sql)));
        lexer.setSqlMode(sessionVariable.getSqlMode());
        if (Config.enable_concurrent_parse_optimization) {
            DFA[] lexerDecisionDFA = new DFA[StarRocksLexer._ATN.getNumberOfDecisions()];
            for (int i = 0; i < StarRocksLexer._ATN.getNumberOfDecisions(); i++) {
                lexerDecisionDFA[i] = new DFA(StarRocksLexer._ATN.getDecisionState(i), i);
            }
            lexer.setInterpreter(new LexerATNSimulator(
                    lexer,
                    StarRocksLexer._ATN,
                    lexerDecisionDFA,
                    new PredictionContextCache()
            ));
        }
        CommonTokenStream tokenStream = new CommonTokenStream(lexer);
        int exprLimit = Math.max(Config.expr_children_limit, sessionVariable.getExprChildrenLimit());
        int tokenLimit = Math.max(MIN_TOKEN_LIMIT, sessionVariable.getParseTokensLimit());
        com.starrocks.sql.parser.StarRocksParser parser = new com.starrocks.sql.parser.StarRocksParser(tokenStream);
        parser.removeErrorListeners();
        parser.addErrorListener(new ErrorHandler());
        parser.removeParseListeners();
        parser.addParseListener(new PostProcessListener(tokenLimit, exprLimit));
        if (!Config.enable_parser_context_cache || Config.enable_concurrent_parse_optimization) {
            DFA[] decisionDFA = new DFA[parser.getATN().getNumberOfDecisions()];
            for (int i = 0; i < parser.getATN().getNumberOfDecisions(); i++) {
                decisionDFA[i] = new DFA(parser.getATN().getDecisionState(i), i);
            }
            parser.setInterpreter(new ParserATNSimulator(parser, parser.getATN(), decisionDFA, new PredictionContextCache()));
        }

        try {
            // inspire by https://github.com/antlr/antlr4/issues/192#issuecomment-15238595
            // try SLL mode with BailErrorStrategy firstly
            parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
            parser.setErrorHandler(new StarRocksBailErrorStrategy());
            return Pair.create(parseFunction.apply(parser), parser);
        } catch (ParseCancellationException e) {
            // if we fail, parse with LL mode with our own error strategy
            // rewind input stream
            tokenStream.seek(0);
            parser.reset();
            parser.getInterpreter().setPredictionMode(PredictionMode.LL);
            parser.setErrorHandler(new StarRocksDefaultErrorStrategy());
            return Pair.create(parseFunction.apply(parser), parser);
        }
    }
}
