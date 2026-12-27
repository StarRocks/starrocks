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

import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.authorization.ranger.hive.RangerHiveAccessController;
import com.starrocks.authorization.ranger.starrocks.RangerStarRocksAccessController;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import mockit.Mock;
import mockit.MockUp;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public class RangerClusterNameTest {
    private final boolean enabledByDefault = Config.ranger_plugin_cluster_name_enabled;

    @AfterEach
    public void tearDown() {
        Config.ranger_plugin_cluster_name_enabled = enabledByDefault;
    }

    private static String clusterNameOf(String configured) {
        RangerStarRocksAccessRequest request = RangerStarRocksAccessRequest.createAccessRequest(
                new RangerAccessResourceImpl(), new UserIdentity("u", "%"), Set.of(), "select", configured);
        return request.getClusterName();
    }

    @Test
    public void testConfiguredClusterNameIsIgnoredByDefault() {
        Assertions.assertFalse(enabledByDefault);
        Assertions.assertEquals("starrocks", clusterNameOf("cluster_a"));
    }

    @Test
    public void testConfiguredClusterNameIsSentWhenEnabled() {
        Config.ranger_plugin_cluster_name_enabled = true;
        Assertions.assertEquals("cluster_a", clusterNameOf("cluster_a"));
    }

    @Test
    public void testDefaultsToStarrocksWhenNotConfigured() {
        Config.ranger_plugin_cluster_name_enabled = true;
        Assertions.assertEquals("starrocks", clusterNameOf(null));
        Assertions.assertEquals("starrocks", clusterNameOf(""));
        Assertions.assertEquals("starrocks", clusterNameOf("  "));
    }

    /**
     * A plugin that already has {@code access.cluster.name} set keeps sending {@code starrocks} after an upgrade, so
     * policies written against it keep matching, until the FE config opts in. Covers StarRocks and Hive services.
     */
    @Test
    public void testPluginWithClusterNameAlreadySet() throws AccessDeniedException {
        List<String> sent = new ArrayList<>();
        new MockUp<RangerBasePlugin>() {
            @Mock
            void init() {
            }

            @Mock
            String getClusterName() {
                return "cluster_a";
            }

            @Mock
            RangerAccessResult isAccessAllowed(RangerAccessRequest request) {
                sent.add(request.getClusterName());
                RangerAccessResult result = new RangerAccessResult(0, "service", null, request);
                result.setIsAllowed(true);
                return result;
            }
        };
        List<RangerAccessController> controllers =
                List.of(new RangerStarRocksAccessController(), new RangerHiveAccessController("hive_service", false));

        for (boolean enabled : new boolean[] {false, true}) {
            Config.ranger_plugin_cluster_name_enabled = enabled;
            for (RangerAccessController controller : controllers) {
                controller.hasPermission(new RangerAccessResourceImpl(), new UserIdentity("u", "%"), Set.of(),
                        PrivilegeType.SELECT);
            }
        }

        Assertions.assertEquals(List.of("starrocks", "starrocks", "cluster_a", "cluster_a"), sent);
    }
}
