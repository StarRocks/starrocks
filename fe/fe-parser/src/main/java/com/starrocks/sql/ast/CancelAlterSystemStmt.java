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

import java.util.LinkedList;
import java.util.List;

public class CancelAlterSystemStmt extends CancelStmt {

    protected List<String> hostPorts;
    private final List<HostPort> hostPortPairs;
    // True for CANCEL DECOMMISSION COMPUTE NODE, false for CANCEL DECOMMISSION BACKEND.
    private final boolean computeNode;

    public CancelAlterSystemStmt(List<String> hostPorts) {
        this(hostPorts, NodePosition.ZERO);
    }

    public CancelAlterSystemStmt(List<String> hostPorts, NodePosition pos) {
        this(hostPorts, false, pos);
    }

    public CancelAlterSystemStmt(List<String> hostPorts, boolean computeNode, NodePosition pos) {
        super(pos);
        this.hostPorts = hostPorts;
        this.hostPortPairs = new LinkedList<>();
        this.computeNode = computeNode;
    }

    public boolean isComputeNode() {
        return computeNode;
    }

    public List<String> getHostPorts() {
        return hostPorts;
    }

    public List<HostPort> getHostPortPairs() {
        return hostPortPairs;
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return visitor.visitCancelAlterSystemStatement(this, context);
    }
}
