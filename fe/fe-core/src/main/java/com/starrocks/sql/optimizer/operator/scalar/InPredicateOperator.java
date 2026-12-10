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

import com.starrocks.sql.optimizer.operator.OperatorType;

import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class InPredicateOperator extends PredicateOperator {
    private final boolean isNotIn;
    private final boolean isSubquery;

    public InPredicateOperator(ScalarOperator... arguments) {
        super(OperatorType.IN, arguments);
        this.isNotIn = false;
        this.isSubquery = false;
        incrDepth(arguments);
    }

    public InPredicateOperator(boolean isNotIn, ScalarOperator... arguments) {
        super(OperatorType.IN, arguments);
        this.isNotIn = isNotIn;
        this.isSubquery = false;
        incrDepth(arguments);
    }

    public InPredicateOperator(boolean isNotIn, boolean isSubquery, ScalarOperator... arguments) {
        super(OperatorType.IN, arguments);
        this.isNotIn = isNotIn;
        this.isSubquery = isSubquery;
        incrDepth(arguments);
    }

    public InPredicateOperator(boolean isNotIn, List<ScalarOperator> arguments) {
        super(OperatorType.IN, arguments);
        this.isNotIn = isNotIn;
        this.isSubquery = false;
        incrDepth(arguments);
    }

    public boolean isSubquery() {
        return isSubquery;
    }

    public boolean isNotIn() {
        return isNotIn;
    }

    /**
     * An IN predicate of the same kind with the given negation and arguments. Rewrites that negate or rebuild an
     * IN predicate must go through this rather than the constructor: a LargeInPredicateOperator keeps only the
     * first value of its list among its arguments, so rebuilding it as a plain IN would silently keep that value
     * alone.
     */
    public InPredicateOperator withArguments(boolean isNotIn, List<ScalarOperator> arguments) {
        return new InPredicateOperator(isNotIn, arguments);
    }

    public boolean allValuesMatch(Predicate<? super ScalarOperator> lambda) {
        return getChildren().stream().skip(1).allMatch(lambda);
    }

    public boolean hasAnyNullValues() {
        return getChildren().stream().skip(1)
                .anyMatch(child -> (child.isConstantRef() && ((ConstantOperator) child).isNull()));
    }

    public List<ScalarOperator> getListChildren() {
        return getChildren().subList(1, getChildren().size());
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(getChild(0)).append(" ");
        if (isNotIn) {
            sb.append("NOT ");
        }

        sb.append("IN (");
        sb.append(getChildren().stream().skip(1).map(ScalarOperator::toString).collect(Collectors.joining(", ")));
        sb.append(")");
        return sb.toString();
    }

    @Override
    public <R, C> R accept(ScalarOperatorVisitor<R, C> visitor, C context) {
        return  visitor.visitInPredicate(this, context);
    }

    @Override
    public String debugString() {
        StringBuilder sb = new StringBuilder();
        sb.append(getChild(0).debugString()).append(" ");
        if (isNotIn) {
            sb.append("NOT ");
        }

        sb.append("IN (");
        sb.append(getChildren().stream().skip(1).map(ScalarOperator::debugString).collect(Collectors.joining(", ")));
        sb.append(")");
        return sb.toString();
    }

    @Override
    public boolean equalsSelf(Object o) {
        if (!super.equalsSelf(o)) {
            return false;
        }
        InPredicateOperator that = (InPredicateOperator) o;
        return isNotIn == that.isNotIn && isSubquery == that.isSubquery;
    }

    @Override
    public boolean equivalent(Object obj) {
        if (!super.equivalent(obj)) {
            return false;
        }
        InPredicateOperator that = (InPredicateOperator) obj;
        return isNotIn == that.isNotIn && isSubquery == that.isSubquery;
    }

    @Override
    public int hashCodeSelf() {
        return Objects.hash(super.hashCodeSelf(), isNotIn, isSubquery);
    }
}
