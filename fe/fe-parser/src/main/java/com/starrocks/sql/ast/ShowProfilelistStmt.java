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

import com.starrocks.sql.parser.NodePosition;

public class ShowProfilelistStmt extends ShowStmt {
    private final int limit;

    public ShowProfilelistStmt(int limit, NodePosition pos) {
        super(pos);
        this.limit = limit;
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return visitor.visitShowProfilelistStatement(this, context);
    }

    // The parsed LIMIT is kept in limitElement, which the analyzer resolves when it is a user variable;
    // the int limit is only for a statement built without one. OFFSET is not supported.
    public int getLimit() {
        return limitElement != null ? (int) limitElement.getLimit() : limit;
    }
}