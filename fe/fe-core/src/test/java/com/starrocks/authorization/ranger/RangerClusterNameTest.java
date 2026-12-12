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
package com.starrocks.authorization.ranger;

import com.starrocks.catalog.UserIdentity;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Set;

public class RangerClusterNameTest {
    private static String clusterNameOf(String configured) {
        RangerStarRocksAccessRequest request = RangerStarRocksAccessRequest.createAccessRequest(
                new RangerAccessResourceImpl(), new UserIdentity("u", "%"), Set.of(), "select", configured);
        return request.getClusterName();
    }

    @Test
    public void testConfiguredClusterNameIsSent() {
        Assertions.assertEquals("cluster_a", clusterNameOf("cluster_a"));
    }

    @Test
    public void testDefaultsToStarrocksWhenNotConfigured() {
        Assertions.assertEquals("starrocks", clusterNameOf(null));
        Assertions.assertEquals("starrocks", clusterNameOf(""));
        Assertions.assertEquals("starrocks", clusterNameOf("  "));
    }
}
