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

package com.starrocks.service;

import com.starrocks.authentication.UserIdentityUtils;
import com.starrocks.authorization.AccessControlProvider;
import com.starrocks.authorization.AccessController;
import com.starrocks.authorization.ranger.RangerStarRocksAccessRequest;
import com.starrocks.authorization.ranger.hive.RangerHiveAccessController;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.connector.hive.MockedHiveMetadata;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.plan.ConnectorPlanTestBase;
import com.starrocks.thrift.TAuthInfo;
import com.starrocks.thrift.TDescribeTableParams;
import com.starrocks.thrift.TGetTablesInfoRequest;
import com.starrocks.thrift.TGetTablesParams;
import com.starrocks.thrift.TUserIdentity;
import mockit.Mock;
import mockit.MockUp;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * When the BE scans information_schema, it asks the FE on behalf of the session's user, and the FE rebuilds the
 * caller in a new context. The Ranger checks made there must carry the session's ranger_access_cluster_name, as the
 * session's own checks do, or a session would see in information_schema what another cluster name allows.
 */
public class SchemaRpcRangerAccessClusterNameTest extends ConnectorPlanTestBase {
    private static final String HIVE = MockedHiveMetadata.MOCKED_HIVE_CATALOG_NAME;
    private static final String DB = MockedHiveMetadata.MOCKED_TPCH_DB_NAME;

    private final ConcurrentLinkedQueue<String> sentClusterNames = new ConcurrentLinkedQueue<>();
    private AccessController previous;

    @BeforeEach
    public void installRangerForHive() {
        new MockUp<RangerBasePlugin>() {
            @Mock
            void init() {
            }

            @Mock
            RangerAccessResult isAccessAllowed(RangerAccessRequest request) {
                sentClusterNames.add(request.getClusterName());
                RangerAccessResult result = new RangerAccessResult(1, "hive", new RangerServiceDef(),
                        new RangerAccessRequestImpl());
                result.setIsAllowed(true);
                return result;
            }
        };
        previous = Authorizer.getInstance().catalogToAccessControl.put(HIVE,
                new RangerHiveAccessController("hive_rpc_test", false));
    }

    @AfterEach
    public void restoreAccessControl() {
        AccessControlProvider provider = Authorizer.getInstance();
        if (previous == null) {
            provider.catalogToAccessControl.remove(HIVE);
        } else {
            provider.catalogToAccessControl.put(HIVE, previous);
        }
    }

    @Test
    public void testTableNamesAndColumnsRpcsCarryTheSessionClusterName() throws Exception {
        TUserIdentity caller = caller("gw");
        Assertions.assertEquals("gw", caller.getRanger_access_cluster_name());

        Assertions.assertFalse(new FrontendServiceImpl(null).getTableNames(tables(caller)).getTables().isEmpty());
        Assertions.assertFalse(new FrontendServiceImpl(null).describeTable(describe(caller)).getColumns().isEmpty());
        assertAllSent("gw");
    }

    @Test
    public void testTablesInfoRpcCarriesTheSessionClusterName() throws Exception {
        // information_schema.tables lists the databases with one context and the tables with another one built
        // from it (InformationSchemaDataSource.AuthDbRequestResult#buildConnectContext).
        TAuthInfo authInfo = new TAuthInfo();
        authInfo.setCurrent_user_ident(caller("gw"));
        authInfo.setCatalog_name(HIVE);
        authInfo.setPattern(DB);
        TGetTablesInfoRequest request = new TGetTablesInfoRequest();
        request.setAuth_info(authInfo);

        Assertions.assertFalse(InformationSchemaDataSource.generateTablesInfoResponse(request).getTables_infos()
                .isEmpty());
        assertAllSent("gw");
    }

    @Test
    public void testUnpinnedSessionCarriesTheConfiguredClusterName() throws Exception {
        TUserIdentity caller = caller("");
        Assertions.assertFalse(caller.isSetRanger_access_cluster_name());

        new FrontendServiceImpl(null).getTableNames(tables(caller));
        assertAllSent(RangerStarRocksAccessRequest.DEFAULT_CLUSTER_NAME);
    }

    private void assertAllSent(String clusterName) {
        Assertions.assertFalse(sentClusterNames.isEmpty(), "no Ranger request was made");
        for (String sent : sentClusterNames) {
            Assertions.assertEquals(clusterName, sent);
        }
    }

    /** What the BE forwards: the identity of the session, as the FE planned the scan. */
    private static TUserIdentity caller(String rangerAccessClusterName) {
        ConnectContext session = new ConnectContext();
        session.setCurrentUserIdentity(UserIdentity.createEphemeralUserIdent("rpc_hive_user", "%"));
        session.setCurrentRoleIds(new HashSet<>());
        session.setGroups(Set.of());
        session.getSessionVariable().setRangerAccessClusterName(rangerAccessClusterName);
        return UserIdentityUtils.callerToThrift(session);
    }

    private static TDescribeTableParams describe(TUserIdentity caller) {
        TDescribeTableParams params = new TDescribeTableParams();
        params.setCatalog_name(HIVE);
        params.setDb(DB);
        params.setTable_name("region");
        params.setCurrent_user_ident(caller);
        return params;
    }

    private static TGetTablesParams tables(TUserIdentity caller) {
        TGetTablesParams params = new TGetTablesParams();
        params.setCatalog_name(HIVE);
        params.setDb(DB);
        params.setCurrent_user_ident(caller);
        return params;
    }
}
