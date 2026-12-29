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

package com.starrocks.sql.ast.expression;

import com.google.common.base.Preconditions;
import com.starrocks.sql.ast.AstVisitor;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.type.Type;
import com.starrocks.type.VarcharType;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;

public class StringLiteral extends LiteralExpr {
    protected String value;

    protected String sqlStr;

    public StringLiteral() {
        super(NodePosition.ZERO);
        type = VarcharType.VARCHAR;
    }

    public StringLiteral(String value) {
        this(value, NodePosition.ZERO);
    }

    public StringLiteral(String value, NodePosition pos) {
        super(pos);
        this.value = value;
        type = VarcharType.VARCHAR;
        analysisDone();
    }

    /**
     * A literal of the given string type, such as CHAR(n) or VARCHAR(n). The other constructors type it VARCHAR.
     */
    public StringLiteral(String value, Type type) {
        this(value, NodePosition.ZERO);
        Preconditions.checkArgument(type != null && (type.isChar() || type.isVarchar()),
                "not a CHAR or VARCHAR type: %s", type);
        this.type = type;
    }

    protected StringLiteral(StringLiteral other) {
        super(other);
        value = other.value;
    }

    @Override
    public Expr clone() {
        return new StringLiteral(this);
    }

    @Override
    public int compareLiteral(LiteralExpr expr) {
        if (expr instanceof NullLiteral) {
            return 1;
        }
        if (expr == MaxLiteral.MAX_VALUE) {
            return -1;
        }
        // Compare the UTF-8 bytes as unsigned values, then the lengths, the way BE and the storage engine compare
        // strings (memcmp, a prefix first). Java bytes are signed, so a plain byte compare puts every non-ASCII value
        // before 'A'.
        byte[] thisBytes = value.getBytes(StandardCharsets.UTF_8);
        byte[] otherBytes = expr.getStringValue().getBytes(StandardCharsets.UTF_8);
        int i = Arrays.mismatch(thisBytes, otherBytes);
        if (i < 0) {
            return 0;
        }
        if (i < thisBytes.length && i < otherBytes.length) {
            return Integer.compare(Byte.toUnsignedInt(thisBytes[i]), Byte.toUnsignedInt(otherBytes[i]));
        }
        // One value is a prefix of the other. BE stores a CHAR value padded with NULs and cuts it at the first NUL when
        // it reads it, so a CHAR value that goes on with a NUL equals its prefix. A NUL is an ordinary byte in a
        // VARCHAR: 'a' and 'a\0b' are two values, and 'a' sorts first.
        // TODO: this is not all of the CHAR semantics. BE sees a CHAR value only up to its first NUL, so 'a\0b' and
        // 'a\0c' are both 'a' there and equal, but they differ at the byte after the NUL and compare unequal above.
        // Cutting the CHAR side at its first NUL before comparing would fix that; it waits for BE to cut CHAR values
        // at the first NUL on write as well, and for a plan for existing CHAR partition values that would then clash.
        if (getType().isChar() || expr.getType().isChar()) {
            byte next = thisBytes.length > otherBytes.length ? thisBytes[i] : otherBytes[i];
            if (next == 0x00) {
                return 0;
            }
        }
        return thisBytes.length < otherBytes.length ? -1 : 1;
    }

    @Override
    public Object getRealObjectValue() {
        return value;
    }

    public String getValue() {
        return value;
    }

    @Override
    public boolean isMinValue() {
        return false;
    }


    // FIXME: modify by zhaochun
    public String getUnescapedValue() {
        // Unescape string exactly like Hive does. Hive's method assumes
        // quotes so we add them here to reuse Hive's code.
        return value;
    }

    @Override
    public String getStringValue() {
        return value;
    }

    @Override
    public long getLongValue() {
        return Long.parseLong(value);
    }

    @Override
    public double getDoubleValue() {
        return Double.parseDouble(value);
    }

    @Override
    public int hashCode() {
        // Leaves out the type: a CHAR and a VARCHAR literal of the same text are equal.
        return Objects.hashCode(value);
    }

    /**
     * A literal for a value of a column of the given type: typed CHAR for a CHAR column, so that it compares with CHAR
     * semantics (see {@link #compareLiteral}), VARCHAR for any other column.
     */
    public static StringLiteral forColumnType(String value, Type columnType) {
        return columnType != null && columnType.isChar()
                ? new StringLiteral(value, columnType)
                : new StringLiteral(value);
    }

    public static StringLiteral create(String value) {
        if (value.length() > LargeStringLiteral.LEN_LIMIT) {
            return new LargeStringLiteral(value, NodePosition.ZERO);
        } else {
            return new StringLiteral(value);
        }
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return visitor.visitStringLiteral(this, context);
    }
}
