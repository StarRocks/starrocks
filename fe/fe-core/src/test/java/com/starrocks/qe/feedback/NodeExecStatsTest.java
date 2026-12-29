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

package com.starrocks.qe.feedback;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class NodeExecStatsTest {
    @Test
    public void testBuildFromKeepsEveryCounter() {
        NodeExecStats stats = new NodeExecStats(1, 100, 10, 3, 4, 5);
        NodeExecStats copy = NodeExecStats.Builder.buildFrom(stats).build();
        Assertions.assertEquals(1, copy.getNodeId());
        Assertions.assertEquals(100, copy.getPushRows());
        Assertions.assertEquals(10, copy.getPullRows());
        Assertions.assertEquals(3, copy.getPredFilterRows());
        Assertions.assertEquals(4, copy.getIndexFilterRows());
        Assertions.assertEquals(5, copy.getRfFilterRows());

        // raising the pull rows to a node's limit leaves its push rows as they were
        NodeExecStats limited = NodeExecStats.Builder.buildFrom(stats).setPullRows(20).build();
        Assertions.assertEquals(100, limited.getPushRows());
        Assertions.assertEquals(20, limited.getPullRows());
    }
}
