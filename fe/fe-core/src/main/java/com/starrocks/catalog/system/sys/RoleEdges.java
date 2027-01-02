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
package com.starrocks.catalog.system.sys;

import com.starrocks.authorization.AuthorizationMgr;
import com.starrocks.authorization.RolePrivilegeCollectionV2;
import com.starrocks.authorization.UserPrivilegeCollectionV2;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.catalog.system.SystemId;
import com.starrocks.catalog.system.SystemTable;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TGetRoleEdgesItem;
import com.starrocks.thrift.TGetRoleEdgesRequest;
import com.starrocks.thrift.TGetRoleEdgesResponse;
import com.starrocks.thrift.TSchemaTableType;
import com.starrocks.type.TypeFactory;

import java.util.List;
import java.util.Set;

import static com.starrocks.catalog.system.SystemTable.NAME_CHAR_LEN;
import static com.starrocks.catalog.system.SystemTable.builder;

public class RoleEdges {
    private static final String NAME = "role_edges";

    public static SystemTable create() {
        return new SystemTable(SystemId.ROLE_EDGES_ID, NAME, Table.TableType.SCHEMA,
                builder()
                        .column("FROM_ROLE", TypeFactory.createVarcharType(NAME_CHAR_LEN))
                        .column("TO_ROLE", TypeFactory.createVarcharType(NAME_CHAR_LEN))
                        .column("TO_USER", TypeFactory.createVarcharType(NAME_CHAR_LEN))
                        .column("IS_DEFAULT", TypeFactory.createVarcharType(3))
                        .build(),
                TSchemaTableType.STARROCKS_ROLE_EDGES);
    }

    public static TGetRoleEdgesResponse getRoleEdges(TGetRoleEdgesRequest request) {
        AuthorizationMgr authorizationManager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        TGetRoleEdgesResponse tGetRoleEdgesResponse = new TGetRoleEdgesResponse();

        List<String> allRoles = authorizationManager.getAllRoles();
        for (String roleName : allRoles) {
            RolePrivilegeCollectionV2 rolePrivilegeCollection =
                    authorizationManager.getRolePrivilegeCollection(roleName);
            if (rolePrivilegeCollection == null) {
                continue;
            }
            Set<Long> parentRoleIds = rolePrivilegeCollection.getParentRoleIds();
            for (Long parentRoleId : parentRoleIds) {
                RolePrivilegeCollectionV2 parentRoleCollection =
                        authorizationManager.getRolePrivilegeCollection(parentRoleId);
                if (parentRoleCollection == null) {
                    continue;
                }
                TGetRoleEdgesItem tGetRoleEdgesItem = new TGetRoleEdgesItem();
                tGetRoleEdgesItem.setFrom_role(parentRoleCollection.getName());
                tGetRoleEdgesItem.setTo_role(roleName);
                tGetRoleEdgesItem.setIs_default("NO");
                tGetRoleEdgesResponse.addToRole_edges(tGetRoleEdgesItem);
            }
        }

        Set<UserIdentity> allUsers = authorizationManager.getAllUserIdentities();
        for (UserIdentity userIdentity : allUsers) {
            UserPrivilegeCollectionV2 userPrivilegeCollection =
                    authorizationManager.getUserPrivilegeCollection(userIdentity);
            if (userPrivilegeCollection == null) {
                continue;
            }
            Set<Long> parentRoleIds = userPrivilegeCollection.getAllRoles();
            Set<Long> defaultRoleIds = userPrivilegeCollection.getDefaultRoleIds();
            for (Long parentRoleId : parentRoleIds) {
                RolePrivilegeCollectionV2 parentRoleCollection =
                        authorizationManager.getRolePrivilegeCollection(parentRoleId);
                if (parentRoleCollection == null) {
                    continue;
                }
                TGetRoleEdgesItem tGetRoleEdgesItem = new TGetRoleEdgesItem();
                tGetRoleEdgesItem.setFrom_role(parentRoleCollection.getName());
                tGetRoleEdgesItem.setTo_user(userIdentity.toString());
                String isDefault = (defaultRoleIds.contains(parentRoleId)) ? "YES" : "NO";
                tGetRoleEdgesItem.setIs_default(isDefault);
                tGetRoleEdgesResponse.addToRole_edges(tGetRoleEdgesItem);
            }
        }

        return tGetRoleEdgesResponse;
    }
}
