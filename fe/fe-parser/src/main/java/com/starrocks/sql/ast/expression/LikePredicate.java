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

import java.util.Objects;

public class LikePredicate extends Predicate {

    public enum Operator {
        LIKE("LIKE"),
        REGEXP("REGEXP");

        private final String description;

        Operator(String description) {
            this.description = description;
        }

        @Override
        public String toString() {
            return description;
        }
    }

    private final Operator op;
    // Retain the Trino syntax boundary even though custom ESCAPE evaluation is not supported here.
    private final boolean hasExplicitEscape;

    public LikePredicate(Operator op, Expr e1, Expr e2) {
        this(op, e1, e2, NodePosition.ZERO);
    }

    public LikePredicate(Operator op, Expr e1, Expr e2, NodePosition pos) {
        this(op, e1, e2, pos, false);
    }

    public LikePredicate(Operator op, Expr e1, Expr e2, NodePosition pos, boolean hasExplicitEscape) {
        super(pos);
        this.op = op;
        this.hasExplicitEscape = hasExplicitEscape;
        Preconditions.checkNotNull(e1);
        children.add(e1);
        Preconditions.checkNotNull(e2);
        children.add(e2);
    }

    protected LikePredicate(LikePredicate other) {
        super(other);
        op = other.op;
        hasExplicitEscape = other.hasExplicitEscape;
    }

    @Override
    public Expr clone() {
        return new LikePredicate(this);
    }

    public Operator getOp() {
        return this.op;
    }

    public boolean hasExplicitEscape() {
        return hasExplicitEscape;
    }

    @Override
    public boolean equalsWithoutChild(Object obj) {
        if (!super.equalsWithoutChild(obj)) {
            return false;
        }
        LikePredicate other = (LikePredicate) obj;
        return other.op == op && other.hasExplicitEscape == hasExplicitEscape;
    }


    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), op, hasExplicitEscape);
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context)  {
        return visitor.visitLikePredicate(this, context);
    }
}
