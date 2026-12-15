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

import com.starrocks.sql.ast.AstVisitor;
import com.starrocks.sql.parser.NodePosition;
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
        // before 'A'. A NUL is an ordinary byte here: 'a' and 'a\0b' are two VARCHAR values, so 'a' sorts first.
        // A native CHAR partition value is cut at its first NUL (PartitionValue.getNativeValue), as BE does.
        byte[] thisBytes = value.getBytes(StandardCharsets.UTF_8);
        byte[] otherBytes = expr.getStringValue().getBytes(StandardCharsets.UTF_8);
        return Integer.signum(Arrays.compareUnsigned(thisBytes, otherBytes));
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
        return Objects.hash(super.hashCode(), value);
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
