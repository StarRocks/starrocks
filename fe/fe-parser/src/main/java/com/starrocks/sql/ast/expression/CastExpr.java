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

import java.util.Objects;

public class CastExpr extends Expr {

    // Only set for explicit casts. Null for implicit casts.
    private final TypeDef targetTypeDef;

    // True if this is a "pre-analyzed" implicit cast.
    private boolean isImplicit;

    // True if this cast does not change the type.
    private boolean noOp = false;

    // True for a cast to the type of a column whose sink checks its DECIMAL values: one past the range of the storage type
    // is not NULL, but a value that the sink reports.
    private final boolean keepsDecimalOverflow;

    public CastExpr(Type targetType, Expr e) {
        this(targetType, e, NodePosition.ZERO);
    }

    public CastExpr(Type targetType, Expr e, NodePosition pos) {
        super(pos);
        Preconditions.checkArgument(targetType.isValid());
        Preconditions.checkNotNull(e);
        type = targetType;
        targetTypeDef = null;
        isImplicit = true;
        keepsDecimalOverflow = false;

        children.add(e);
        Type childType = getChild(0).getType();

        // The child may not have a type before the analysis
        if (childType != null && childType.isValid() && childType.matchesType(type)) {
            noOp = true;
        }
        analysisDone();
    }

    /**
     * Copy constructor used in clone().
     */
    public CastExpr(TypeDef targetTypeDef, Expr e) {
        this(targetTypeDef, e, NodePosition.ZERO);
    }

    public CastExpr(TypeDef targetTypeDef, Expr e, NodePosition pos) {
        super(pos);
        Preconditions.checkNotNull(targetTypeDef);
        Preconditions.checkNotNull(e);
        this.targetTypeDef = targetTypeDef;
        isImplicit = false;
        keepsDecimalOverflow = false;
        children.add(e);
    }

    protected CastExpr(CastExpr other) {
        this(other, other.keepsDecimalOverflow);
    }

    private CastExpr(CastExpr other, boolean keepsDecimalOverflow) {
        super(other);
        targetTypeDef = other.targetTypeDef;
        isImplicit = other.isImplicit;
        noOp = other.noOp;
        this.keepsDecimalOverflow = keepsDecimalOverflow;
    }

    public CastExpr withDecimalOverflowKept(boolean keepsDecimalOverflow) {
        return new CastExpr(this, keepsDecimalOverflow);
    }

    public boolean keepsDecimalOverflow() {
        return keepsDecimalOverflow;
    }

    public TypeDef getTargetTypeDef() {
        return targetTypeDef;
    }

    public boolean isNoOp() {
        return noOp;
    }

    @Override
    public Expr clone() {
        return new CastExpr(this);
    }

    public boolean isImplicit() {
        return isImplicit;
    }

    public void setImplicit(boolean implicit) {
        isImplicit = implicit;
    }

    public void setNoOpForReset(boolean value) {
        noOp = value;
    }

    @Override
    public boolean isNullable() {
        Expr fromExpr = getChild(0);
        if (fromExpr.getType().isFullyCompatible(getType())) {
            return fromExpr.isNullable();
        }
        return true;
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return visitor.visitCastExpr(this, context);
    }

    @Override
    public boolean equalsWithoutChild(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equalsWithoutChild(o)) {
            return false;
        }
        CastExpr castExpr = (CastExpr) o;

        if (targetTypeDef != null && !targetTypeDef.getType().equals(castExpr.getTargetTypeDef().getType())) {
            return false;
        }

        return isImplicit == castExpr.isImplicit && keepsDecimalOverflow == castExpr.keepsDecimalOverflow;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), targetTypeDef == null ? null : targetTypeDef.getType());
    }

    @Override
    public boolean isSelfMonotonic() {
        // It's very tempting to think cast is monotonic, but that's not true.
        // For example `cast(bigint to tinyint) < 10`
        // maybe min/max value will overflow tinyint, and we will get NULL value, so `NULL is true` is false.
        // but some values between min/max value like 5,6,7,8 can be evaluated to true.
        return false;
    }
}
