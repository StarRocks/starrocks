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
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;

import java.util.Objects;

public class CastOperator extends CallOperator {
    private final boolean isImplicit;

<<<<<<< HEAD
=======
    // See CastExpr
    private final boolean keepsDecimalOverflow;

    // An explicit cast. A rule that adds a cast for its own purposes should mark it implicit, or a cast to a DECIMAL
    // also checks its precision (checksDecimalPrecision)
>>>>>>> 0efefc9 ([BugFix] Check the declared precision of DECIMAL columns when writing Iceberg and Hive tables (#88763))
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

<<<<<<< HEAD
=======
    // Whether a cast turns a DECIMAL value with more digits than its precision, also one in an ARRAY, MAP or
    // STRUCT, into NULL. Only an explicit cast does: an implicit one keeps the value for the sink to check. Nor does
    // a cast between fully compatible types, which the planner takes for one that gives no NULL (isNullable).
    public static boolean checksDecimalPrecision(Type childType, Type type, boolean isImplicit) {
        return checksDecimalPrecision(childType, type, isImplicit, false);
    }

    // A STRUCT cast by name pairs the fields by name, where isFullyCompatible pairs them by position, so an explicit
    // one is checked anyway: a NULL field doesn't make the STRUCT NULL
    public static boolean checksDecimalPrecision(Type childType, Type type, boolean isImplicit, boolean structByName) {
        if (isImplicit || !containsDecimalV3(type) || !isDecimalCastPrecisionCheckEnabled()) {
            return false;
        }
        return (structByName && childType.isStructType() && type.isStructType()) || !childType.isFullyCompatible(type);
    }

    private static boolean isDecimalCastPrecisionCheckEnabled() {
        ConnectContext ctx = ConnectContext.get();
        return ctx == null || ctx.getSessionVariable().isEnableDecimalCastPrecisionCheck();
    }

    // Whether a type is a DECIMALV3 or an ARRAY, MAP or STRUCT with one in it: a cast to any other type has no
    // precision to check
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

    public boolean checksDecimalPrecision() {
        return checksDecimalPrecision(getChild(0).getType(), getType(), isImplicit);
    }

>>>>>>> 0efefc9 ([BugFix] Check the declared precision of DECIMAL columns when writing Iceberg and Hive tables (#88763))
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
