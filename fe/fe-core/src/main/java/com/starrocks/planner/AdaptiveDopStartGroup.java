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

package com.starrocks.planner;

/**
 * When a node's pipelines start in a fragment that uses runtime adaptive DOP.
 *
 * <p>With adaptive DOP the BE puts a CollectStats operator after every scan and every exchange of the
 * fragment. The pipelines behind it are created only after it has seen enough rows to settle their DOP.
 * Pipelines whose source is not behind one, such as a constant UNION or VALUES, are created at once.
 *
 * <p>A hash join or an EXCEPT creates its build operators before the probe operators that look them up.
 * When the probe side is deferred, the BE makes it wait for the build pipeline. Nothing makes a probe side
 * that is created at once wait for a deferred build side. Its probe operators then look up build operators
 * that do not exist yet, and the BE crashes.
 */
final class AdaptiveDopStartGroup {
    enum Start {
        // Behind a CollectStats operator: created once the DOP is settled.
        DEFERRED,
        // Created when the fragment is prepared.
        IMMEDIATE,
        // Merges both kinds of source, so it can be either.
        MIXED
    }

    private AdaptiveDopStartGroup() {
    }

    /**
     * When the pipeline group that produces {@code node}'s output starts.
     */
    static Start of(PlanNode node) {
        if (node instanceof ExchangeNode || node instanceof ScanNode) {
            return Start.DEFERRED;
        }
        if (node instanceof UnionNode union) {
            // The BE runs each child and the constant rows as their own pipelines and joins their groups.
            Start start = union.materializedConstExprLists_.isEmpty() ? null : Start.IMMEDIATE;
            for (PlanNode child : union.getChildren()) {
                start = merge(start, of(child));
            }
            return start == null ? Start.IMMEDIATE : start;
        }
        if (node.getChildren().isEmpty()) {
            return Start.IMMEDIATE;
        }
        // Every other node passes the group of its first child on: the probe side of a join, the build
        // side of a set operation, the input of an aggregation, sort or analytic.
        return of(node.getChild(0));
    }

    /**
     * Whether the build side's operators exist before any probe operator is created.
     */
    static boolean buildCreatedBeforeProbe(PlanNode build, PlanNode probe) {
        return of(build) == Start.IMMEDIATE || of(probe) == Start.DEFERRED;
    }

    private static Start merge(Start left, Start right) {
        if (left == null || left == right) {
            return right;
        }
        return Start.MIXED;
    }
}
