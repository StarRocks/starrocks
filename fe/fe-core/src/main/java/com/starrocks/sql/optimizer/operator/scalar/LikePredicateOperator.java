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

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.sql.optimizer.operator.OperatorType;

import java.util.List;
import java.util.Objects;

public class LikePredicateOperator extends PredicateOperator {
    private final LikeType likeType;
    private final boolean hasExplicitEscape;
    // Only ConsolidateLikesRule populates this bounded source proof; arbitrary REGEXP has no LIKE preimage.
    private final List<String> sourceLikePatterns;
    private final String sourceLikeRegex;

    public LikePredicateOperator(ScalarOperator... arguments) {
        super(OperatorType.LIKE, arguments);
        this.likeType = LikeType.LIKE;
        this.hasExplicitEscape = false;
        this.sourceLikePatterns = List.of();
        this.sourceLikeRegex = null;
        Preconditions.checkState(arguments.length == 2);
        incrDepth(arguments);
    }

    public LikePredicateOperator(LikeType likeType, ScalarOperator... arguments) {
        this(likeType, false, arguments);
    }

    public LikePredicateOperator(LikeType likeType, boolean hasExplicitEscape, ScalarOperator... arguments) {
        super(OperatorType.LIKE, arguments);
        this.likeType = likeType;
        this.hasExplicitEscape = hasExplicitEscape;
        this.sourceLikePatterns = List.of();
        this.sourceLikeRegex = null;
        Preconditions.checkState(arguments.length == 2);
        incrDepth(arguments);
    }

    public LikePredicateOperator(LikeType likeType, List<ScalarOperator> arguments) {
        super(OperatorType.LIKE, arguments);
        this.likeType = likeType;
        this.hasExplicitEscape = false;
        this.sourceLikePatterns = List.of();
        this.sourceLikeRegex = null;
        Preconditions.checkState(arguments != null && arguments.size() == 2);
        incrDepth(arguments);
    }

    public static LikePredicateOperator consolidatedLikes(ScalarOperator column, ConstantOperator regex,
                                                        List<LikePredicateOperator> sources) {
        // Initially cover the two-branch underscore case without adding per-file work to larger/legacy ORs.
        if (sources.isEmpty() || sources.size() > 2) {
            return new LikePredicateOperator(LikeType.REGEXP, column, regex);
        }
        String[] patterns = new String[sources.size()];
        boolean hasUnderscore = false;
        for (int i = 0; i < sources.size(); i++) {
            LikePredicateOperator source = sources.get(i);
            if (source.isRegexp() || source.hasExplicitEscape() || !source.getChild(0).equals(column)
                    || !(source.getChild(1) instanceof ConstantOperator constant) || constant.isNull()
                    || !constant.getType().isStringType()) {
                return new LikePredicateOperator(LikeType.REGEXP, column, regex);
            }
            patterns[i] = ((ConstantOperator) source.getChild(1)).getVarchar();
            hasUnderscore |= patterns[i].indexOf('_') >= 0;
        }
        return hasUnderscore ? new LikePredicateOperator(column, regex, List.of(patterns))
                : new LikePredicateOperator(LikeType.REGEXP, column, regex);
    }

    private LikePredicateOperator(ScalarOperator column, ConstantOperator regex, List<String> sourceLikePatterns) {
        super(OperatorType.LIKE, column, regex);
        this.likeType = LikeType.REGEXP;
        this.hasExplicitEscape = false;
        this.sourceLikePatterns = List.copyOf(sourceLikePatterns);
        this.sourceLikeRegex = regex.getVarchar();
        incrDepth(column, regex);
    }

    public List<String> getSourceLikePatterns() {
        if (sourceLikePatterns.isEmpty()) {
            return sourceLikePatterns;
        }
        // Rewriters may replace children. Never reuse a LIKE proof for a different REGEXP literal.
        return getChild(1) instanceof ConstantOperator constant && !constant.isNull()
                && constant.getType().isStringType() && Objects.equals(sourceLikeRegex, constant.getVarchar())
                ? sourceLikePatterns : List.of();
    }

    public LikePredicateOperator withChildren(List<ScalarOperator> arguments) {
        return new LikePredicateOperator(this, arguments);
    }

    private LikePredicateOperator(LikePredicateOperator source, List<ScalarOperator> arguments) {
        // Scalar normalization mutates children even when a caller supplies Stream.toList()/List.of().
        super(OperatorType.LIKE, Lists.newArrayList(arguments));
        Preconditions.checkState(arguments != null && arguments.size() == 2);
        this.likeType = source.likeType;
        this.hasExplicitEscape = source.hasExplicitEscape;
        this.sourceLikePatterns = source.sourceLikePatterns;
        this.sourceLikeRegex = source.sourceLikeRegex;
        incrDepth(arguments);
    }

    public enum LikeType {
        LIKE,
        REGEXP
    }

    public boolean isRegexp() {
        return LikeType.REGEXP.equals(this.likeType);
    }

    public LikeType getLikeType() {
        return likeType;
    }

    public boolean hasExplicitEscape() {
        return hasExplicitEscape;
    }

    @Override
    public String toString() {
        if (LikeType.LIKE.equals(likeType)) {
            return getChild(0).toString() + " LIKE " + getChild(1).toString();
        }

        return getChild(0).toString() + " REGEXP " + getChild(1).toString();
    }

    @Override
    public <R, C> R accept(ScalarOperatorVisitor<R, C> visitor, C context) {
        return  visitor.visitLikePredicateOperator(this, context);
    }

    @Override
    public String debugString() {
        if (LikeType.LIKE.equals(likeType)) {
            return getChild(0).debugString() + " LIKE " + getChild(1).debugString();
        }

        return getChild(0).debugString() + " REGEXP " + getChild(1).debugString();
    }

    @Override
    public boolean equalsSelf(Object o) {
        if (!super.equalsSelf(o)) {
            return false;
        }
        LikePredicateOperator that = (LikePredicateOperator) o;
        return likeType == that.likeType && hasExplicitEscape == that.hasExplicitEscape
                && sourceLikePatterns.equals(that.sourceLikePatterns) && Objects.equals(sourceLikeRegex, that.sourceLikeRegex);
    }

    @Override
    public boolean equivalent(Object obj) {
        if (!super.equivalent(obj)) {
            return false;
        }
        LikePredicateOperator that = (LikePredicateOperator) obj;
        return likeType == that.likeType && hasExplicitEscape == that.hasExplicitEscape
                && sourceLikePatterns.equals(that.sourceLikePatterns) && Objects.equals(sourceLikeRegex, that.sourceLikeRegex);
    }

    @Override
    public int hashCodeSelf() {
        return Objects.hash(super.hashCodeSelf(), likeType, hasExplicitEscape, sourceLikePatterns, sourceLikeRegex);
    }
}
