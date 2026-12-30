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

package com.starrocks.connector.parser.trino;

import io.trino.sql.parser.ParsingException;
import io.trino.sql.parser.ParsingOptions;
import io.trino.sql.parser.SqlBaseLexer;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.tree.Statement;
import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CommonToken;
import org.antlr.v4.runtime.CommonTokenFactory;
import org.antlr.v4.runtime.TokenSource;
import org.antlr.v4.runtime.misc.Interval;
import org.antlr.v4.runtime.misc.Pair;

import java.math.BigInteger;

import static io.trino.sql.parser.ParsingOptions.DecimalLiteralTreatment.AS_DECIMAL;

public class TrinoParser {
    private static final ParsingOptions PARSING_OPTIONS = new ParsingOptions(AS_DECIMAL);

    // The bundled Trino lexer predates hexadecimal integers. Its DIGIT_IDENTIFIER token
    // already provides the complete lexeme, without touching strings, comments or identifiers.

    private static final CommonTokenFactory HEX_INTEGER_TOKENS = new CommonTokenFactory() {
        @Override
        public CommonToken create(Pair<TokenSource, CharStream> source, int type, String text, int channel,
                                  int start, int stop, int line, int charPositionInLine) {
            if (type == SqlBaseLexer.DIGIT_IDENTIFIER) {
                String literal = source.b.getText(Interval.of(start, stop));
                if (isHexInteger(literal)) {
                    type = SqlBaseLexer.INTEGER_VALUE;
                    // Leave signed BIGINT range checking to Trino's integer AST builder,
                    // including -0x8000000000000000, whose sign is a separate token.
                    String digits = literal.substring(2).replace("_", "");
                    int firstNonzero = 0;
                    while (firstNonzero < digits.length() - 1 && digits.charAt(firstNonzero) == '0') {
                        ++firstNonzero;
                    }
                    digits = digits.substring(firstNonzero);
                    if (digits.length() > 16) {
                        throw new ParsingException("Hexadecimal integer literal is out of range", null,
                                line, charPositionInLine + 1);
                    }
                    text = new BigInteger(digits, 16).toString();
                }
            }
            return super.create(source, type, text, channel, start, stop, line, charPositionInLine);
        }
    };

    private static boolean isHexInteger(String literal) {
        if (literal.length() < 3 || literal.charAt(0) != '0'
                || (literal.charAt(1) != 'x' && literal.charAt(1) != 'X')) {
            return false;
        }
        boolean digitRequired = true;
        for (int i = 2; i < literal.length(); ++i) {
            char c = literal.charAt(i);
            if (c == '_' && (i == 2 || !digitRequired)) {
                digitRequired = true;
            } else if ((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
                digitRequired = false;
            } else {
                return false;
            }
        }
        return !digitRequired;
    }

    public static Statement parse(String query) {
        SqlParser sqlParser = new SqlParser((lexer, parser) -> lexer.setTokenFactory(HEX_INTEGER_TOKENS));
        return sqlParser.createStatement(query, PARSING_OPTIONS);
    }
}
