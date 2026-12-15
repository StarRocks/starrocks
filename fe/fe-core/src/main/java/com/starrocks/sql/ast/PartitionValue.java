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


package com.starrocks.sql.ast;

import com.starrocks.common.AnalysisException;
import com.starrocks.common.util.DateUtils;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.LiteralExprFactory;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.DateType;
import com.starrocks.type.Type;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

public class PartitionValue implements ParseNode {
    // default partition value for `NULL` value
    public static final String STARROCKS_DEFAULT_PARTITION_VALUE = "__STARROCKS_DEFAULT_PARTITION__";

    public static final PartitionValue MAX_VALUE = new PartitionValue();

    private final NodePosition pos;

    private String value;

    private PartitionValue() {
        this.pos = NodePosition.ZERO;
    }

    public PartitionValue(String value) {
        this(value, NodePosition.ZERO);
    }

    public PartitionValue(String value, NodePosition pos) {
        this.pos = pos;
        this.value = value;
    }

    public static PartitionValue ofDateTime(LocalDateTime dateTime) {
        return new PartitionValue(dateTime.format(DateUtils.DATE_FORMATTER_UNIX));
    }

    public static PartitionValue ofDate(LocalDate date) {
        return ofDateTime(LocalDateTime.of(date, LocalTime.MIN));
    }

    /**
     * Convert to string value to literal expr which needs to handle null value
     * @param type partition column type
     */
    public LiteralExpr getValue(Type type) throws AnalysisException {
        if (value != null && value.equalsIgnoreCase(STARROCKS_DEFAULT_PARTITION_VALUE)) {
            return NullLiteral.create(type);
        }

        if (isMax()) {
            return LiteralExprFactory.createInfinity(type, true);
        } else {
            if (type.isDatetime()) {
                try {
                    return LiteralExprFactory.create(value, type);
                } catch (AnalysisException ex) {
                    // partition value allowed DATETIME type like DATE
                    LiteralExpr literalExpr = LiteralExprFactory.create(value, DateType.DATE);
                    literalExpr.setType(DateType.DATETIME);
                    return literalExpr;
                }
            } else {
                return LiteralExprFactory.create(value, type);
            }
        }
    }

    /**
     * The value of a partition of a native table. BE NUL-pads a CHAR value in storage and cuts it at the first
     * NUL wherever it reads or routes one (the page decoder, datum_from_string, the partition router), so
     * 'a\0b' is the CHAR value 'a' in a native table: pruning and the duplicate check use the value cut the same
     * way. BE's LIST router still compares the uncut row value, so OlapTableSink sends it the uncut value.
     * External partition values name files and directories, so they keep their text and use getValue.
     * Only the uncut value is checked against the NULL partition marker: a CHAR value that merely starts with it,
     * such as '__STARROCKS_DEFAULT_PARTITION__\0b', is a non-null value and is cut to the marker's text.
     */
    public LiteralExpr getNativeValue(Type type) throws AnalysisException {
        if (type.isChar() && !isMax() && value != null && !value.equalsIgnoreCase(STARROCKS_DEFAULT_PARTITION_VALUE)) {
            int nul = value.indexOf('\0');
            if (nul >= 0) {
                return LiteralExprFactory.create(value.substring(0, nul), type);
            }
        }
        return getValue(type);
    }

    public boolean isMax() {
        return this == MAX_VALUE;
    }

    public String getStringValue() {
        if (isMax()) {
            return "MAXVALUE";
        } else {
            return value;
        }
    }

    @Override
    public NodePosition getPos() {
        return pos;
    }
}
