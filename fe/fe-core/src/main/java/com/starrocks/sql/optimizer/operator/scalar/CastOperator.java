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


package com.starrocks.sql.optimizer.operator.scalar;

import com.google.common.collect.Lists;
import com.starrocks.type.ArrayType;
import com.starrocks.type.MapType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;

import java.util.Objects;

public class CastOperator extends CallOperator {
    private final boolean isImplicit;

    // See CastExpr
    private final boolean keepsDecimalOverflow;

    public CastOperator(Type returnType, ScalarOperator args) {
        this(returnType, args, false);
    }

    public CastOperator(Type returnType, ScalarOperator args, boolean isImplicit) {
        this(returnType, args, isImplicit, false);
    }

    public CastOperator(Type returnType, ScalarOperator args, boolean isImplicit, boolean keepsDecimalOverflow) {
        super("cast", returnType, Lists.newArrayList(args));
        this.isImplicit = isImplicit;
        this.keepsDecimalOverflow = keepsDecimalOverflow;
    }

    public Type fromType() {
        return getChild(0).getType();
    }

    public boolean isImplicit() {
        return isImplicit;
    }

    public boolean keepsDecimalOverflow() {
        return keepsDecimalOverflow;
    }

    public boolean isTruncatingCharCast() {
        return !isImplicit && getType().isChar() && ((ScalarType) getType()).getLength() >= 0;
    }

    // Whether a type is a DECIMALV3 or an ARRAY, MAP or STRUCT with one in it
    public static boolean containsDecimalV3(Type type) {
        if (type.isDecimalV3()) {
            return true;
        }
        if (type.isArrayType()) {
            return containsDecimalV3(((ArrayType) type).getItemType());
        }
        if (type.isMapType()) {
            MapType mapType = (MapType) type;
            return containsDecimalV3(mapType.getKeyType()) || containsDecimalV3(mapType.getValueType());
        }
        if (type.isStructType()) {
            return ((StructType) type).getFields().stream().anyMatch(field -> containsDecimalV3(field.getType()));
        }
        return false;
    }

    @Override
    public boolean isNullable() {
        ScalarOperator fromOperator = getChild(0);
        if (fromOperator.getType().isFullyCompatible(getType())) {
            return fromOperator.isNullable();
        }
        return true;
    }

    @Override
    public String toString() {
        if (getType().isDecimalOfAnyVersion()) {
            return "cast(" + getChild(0).toString() + " as " + getType() + ")";
        } else {
            return "cast(" + getChild(0).toString() + " as " + getType().toSql() + ")";
        }
    }

    @Override
    public String debugString() {
        return "cast(" + getChild(0).debugString() + " as " + getType().toSql() + ")";
    }

    @Override
    public boolean equalsSelf(Object o) {
        if (!super.equalsSelf(o)) {
            return false;
        }
        CastOperator that = (CastOperator) o;
        return isImplicit == that.isImplicit && keepsDecimalOverflow == that.keepsDecimalOverflow
                && type.equals(that.type);
    }

    @Override
    public int hashCodeSelf() {
        return Objects.hash(super.hashCodeSelf(), isImplicit, keepsDecimalOverflow, type);
    }

    @Override
    public <R, C> R accept(ScalarOperatorVisitor<R, C> visitor, C context) {
        return  visitor.visitCastOperator(this, context);
    }
}
