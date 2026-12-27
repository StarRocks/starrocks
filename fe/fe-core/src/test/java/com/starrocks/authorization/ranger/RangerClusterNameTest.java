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

import com.starrocks.authorization.PrivilegeType;
import com.starrocks.authorization.ranger.starrocks.RangerStarRocksAccessController;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.qe.ConnectContext;
import com.starrocks.type.IntegerType;
import mockit.Mock;
import mockit.MockUp;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.policyengine.RangerAccessResultProcessor;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public class RangerClusterNameTest {
    private static String clusterNameOf(String configured) {
        RangerStarRocksAccessRequest request = RangerStarRocksAccessRequest.createAccessRequest(
                new RangerAccessResourceImpl(), new UserIdentity("u", "%"), Set.of(), "select", configured, null);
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

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    @Test
    public void testSessionVariableOverridesPluginProperty() {
        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().setRangerAccessClusterName("from_session");
        ctx.setThreadLocalInfo();
        Assertions.assertEquals("from_session", clusterNameOf("cluster_a"));
        Assertions.assertEquals("from_session", clusterNameOf(null));

        // an empty session value falls back to the plugin property, then to the default
        ctx.getSessionVariable().setRangerAccessClusterName("");
        Assertions.assertEquals("cluster_a", clusterNameOf("cluster_a"));
        Assertions.assertEquals("starrocks", clusterNameOf(null));
    }

    @Test
    public void testExplicitContextWithoutThreadLocal() {
        // a check on a thread that has no thread-local session still uses the session it is handed
        ConnectContext.remove();
        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().setRangerAccessClusterName("from_session");
        Assertions.assertEquals("from_session", RangerStarRocksAccessRequest.resolveClusterName("cluster_a", ctx));
        Assertions.assertEquals("cluster_a", RangerStarRocksAccessRequest.resolveClusterName("cluster_a", null));
    }

    @Test
    public void testExplicitContextWinsOverThreadLocal() {
        ConnectContext other = new ConnectContext();
        other.getSessionVariable().setRangerAccessClusterName("other_session");
        other.setThreadLocalInfo();

        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().setRangerAccessClusterName("from_session");
        Assertions.assertEquals("from_session", RangerStarRocksAccessRequest.resolveClusterName("cluster_a", ctx));

        // a session without a value falls back to the plugin property, not to another session's value
        ConnectContext unpinned = new ConnectContext();
        Assertions.assertEquals("cluster_a", RangerStarRocksAccessRequest.resolveClusterName("cluster_a", unpinned));
    }

    @Test
    public void testPermissionCheckSendsClusterNameOfTheCheckedSession() throws Exception {
        List<String> sent = new ArrayList<>();
        new MockUp<RangerBasePlugin>() {
            @Mock
            RangerAccessResult isAccessAllowed(RangerAccessRequest request) {
                sent.add(request.getClusterName());
                RangerAccessResult result = new RangerAccessResult(1, "starrocks",
                        new RangerServiceDef(), new RangerAccessRequestImpl());
                result.setIsAllowed(true);
                return result;
            }
        };

        ConnectContext.remove();
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(new UserIdentity("alice", "%"));
        ctx.getSessionVariable().setRangerAccessClusterName("pinned");
        new RangerStarRocksAccessController().checkSystemAction(ctx, PrivilegeType.OPERATE);
        Assertions.assertEquals(List.of("pinned"), sent);
    }

    @Test
    public void testMaskingAndRowFilterSendClusterNameOfTheCheckedSession() {
        List<String> masking = new ArrayList<>();
        List<String> rowFilter = new ArrayList<>();
        new MockUp<RangerBasePlugin>() {
            @Mock
            RangerAccessResult evalDataMaskPolicies(RangerAccessRequest request,
                                                    RangerAccessResultProcessor resultProcessor) {
                masking.add(request.getClusterName());
                return null;
            }

            @Mock
            RangerAccessResult evalRowFilterPolicies(RangerAccessRequest request,
                                                     RangerAccessResultProcessor resultProcessor) {
                rowFilter.add(request.getClusterName());
                return null;
            }
        };

        ConnectContext.remove();
        ConnectContext ctx = new ConnectContext();
        ctx.setCurrentUserIdentity(new UserIdentity("alice", "%"));
        ctx.getSessionVariable().setRangerAccessClusterName("pinned");
        RangerStarRocksAccessController controller = new RangerStarRocksAccessController();
        RangerAccessResourceImpl resource = new RangerAccessResourceImpl();

        controller.getColumnMaskingExpression(resource, new Column("c1", IntegerType.INT), ctx);
        controller.getColumnMaskingExpressionWithoutAudit(resource, new Column("c1", IntegerType.INT), ctx);
        controller.getRowAccessExpression(resource, ctx);
        controller.getRowAccessExpressionWithoutAudit(resource, ctx);
        Assertions.assertEquals(List.of("pinned", "pinned"), masking);
        Assertions.assertEquals(List.of("pinned", "pinned"), rowFilter);
    }
}
