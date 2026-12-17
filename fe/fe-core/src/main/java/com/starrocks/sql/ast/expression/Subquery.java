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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/analysis/Subquery.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.sql.ast.expression;

import com.google.common.base.Objects;
import com.starrocks.sql.ast.AstVisitor;
import com.starrocks.sql.ast.AstVisitorExtendInterface;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.parser.NodePosition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Class representing a subquery. A Subquery consists of a QueryStmt and has
 * its own Analyzer context.
 */
public class Subquery extends Expr {
    private static final Logger LOG = LoggerFactory.getLogger(Subquery.class);

    // mark work way
    protected boolean useSemiAnti;

    private final QueryStatement queryStatement;


    public boolean isUseSemiAnti() {
        return useSemiAnti;
    }

    public void setUseSemiAnti(boolean useSemiAnti) {
        this.useSemiAnti = useSemiAnti;
    }

    public Subquery(QueryStatement queryStatement) {
        this(queryStatement, queryStatement.getPos());
    }

    public Subquery(QueryStatement queryStatement, NodePosition pos) {
        super(pos);
        this.queryStatement = queryStatement;
    }

    // Keeps the analyzed state (type, ...) of the subquery and shares its statement. Expr.hashCode includes the
    // type, so a clone that loses it is not found in an expression mapping keyed by the analyzed original.
    private Subquery(Subquery other) {
        super(other);
        this.queryStatement = other.queryStatement;
        this.useSemiAnti = other.useSemiAnti;
    }

    public QueryStatement getQueryStatement() {
        return queryStatement;
    }

    @Override
    protected boolean isConstantImpl() {
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(super.hashCode(), queryStatement);
    }

    @Override
    public boolean equalsWithoutChild(Object o) {
        if (!super.equalsWithoutChild(o)) {
            return false;
        }

        if (((Subquery) o).getQueryStatement() == null) {
            return false;
        } else {
            return ((Subquery) o).getQueryStatement().equals(queryStatement);
        }
    }

    @Override
    public Subquery clone() {
<<<<<<< HEAD
        Subquery ret = new Subquery(queryStatement);
=======
        Subquery ret = new Subquery(this);
>>>>>>> 2999b446a48... [BugFix][RB-1174][RB-1424] Keep the analyzed state when cloning a subquery (#73404)
        LOG.debug("SUBQUERY clone old={} new={}",
                System.identityHashCode(this),
                System.identityHashCode(ret));
        return ret;
    }


    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context)  {
        return ((AstVisitorExtendInterface<R, C>) visitor).visitSubqueryExpr(this, context);
    }
}
