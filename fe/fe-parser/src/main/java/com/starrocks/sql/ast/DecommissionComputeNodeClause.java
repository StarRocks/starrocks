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

import java.util.ArrayList;
import java.util.List;

public class DecommissionComputeNodeClause extends ComputeNodeClause {
    // TO: the only nodes the tablets of the decommissioned nodes may be handed over to. Empty means any node.
    private final List<String> targetHostPorts;
    // EXCLUDE: the nodes the tablets of the decommissioned nodes are never handed over to.
    private final List<String> excludeHostPorts;
    private final List<HostPort> targetHostPortPairs = new ArrayList<>();
    private final List<HostPort> excludeHostPortPairs = new ArrayList<>();

    public DecommissionComputeNodeClause(List<String> hostPorts) {
        this(hostPorts, NodePosition.ZERO);
    }

    public DecommissionComputeNodeClause(List<String> hostPorts, NodePosition pos) {
        this(hostPorts, List.of(), List.of(), pos);
    }

    public DecommissionComputeNodeClause(List<String> hostPorts, List<String> targetHostPorts,
                                         List<String> excludeHostPorts, NodePosition pos) {
        super(hostPorts, pos);
        this.targetHostPorts = targetHostPorts;
        this.excludeHostPorts = excludeHostPorts;
    }

    public List<String> getTargetHostPorts() {
        return targetHostPorts;
    }

    public List<String> getExcludeHostPorts() {
        return excludeHostPorts;
    }

    public List<HostPort> getTargetHostPortPairs() {
        return targetHostPortPairs;
    }

    public List<HostPort> getExcludeHostPortPairs() {
        return excludeHostPortPairs;
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context) {
        return visitor.visitDecommissionComputeNodeClause(this, context);
    }
}
