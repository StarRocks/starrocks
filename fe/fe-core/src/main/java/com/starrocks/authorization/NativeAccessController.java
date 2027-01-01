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

package com.starrocks.authorization;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.context.ai.AIProvider;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.pipe.PipeName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class NativeAccessController implements AccessController {
    private static final Logger LOG = LogManager.getLogger(NativeAccessController.class);

    @Override
    public void checkSystemAction(ConnectContext context, PrivilegeType privilegeType)
            throws AccessDeniedException {
        checkObjectTypeAction(context, privilegeType, ObjectType.SYSTEM,
                null);
    }

    @Override
    public void checkAIFunctionAction(ConnectContext context, String family, PrivilegeType privilegeType)
            throws AccessDeniedException {
        if (!PrivilegeType.USAGE.equals(privilegeType) || family == null || "*".equals(family)) {
            throw new AccessDeniedException();
        }
        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        try {
            // Resolve a concrete family before checking wildcard grants; unknown AI metadata must fail closed.
            PEntryObject object = manager.provider.generateObject(ObjectType.AI_FUNCTION, List.of(family));
            PrivilegeCollectionV2 collection = manager.mergePrivilegeCollection(
                    context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds());
            if (!manager.provider.check(ObjectType.AI_FUNCTION, privilegeType, object, collection)) {
                throw new AccessDeniedException();
            }
        } catch (PrivilegeException e) {
            LOG.warn("Failed to check action[{}] on AI FUNCTION {}", privilegeType, family, e);
            throw new AccessDeniedException();
        }
    }

    @Override
    public void checkAIProviderAction(ConnectContext context, AIProvider provider, PrivilegeType privilegeType)
            throws AccessDeniedException {
        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        try {
            PrivilegeCollectionV2 collection = manager.mergePrivilegeCollection(
                    context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds());
            // Authorize the resolved incarnation, never a second lookup by its reusable name.
            PEntryObject object = new AIProviderPEntryObject(provider.getId());
            if (!manager.provider.check(ObjectType.AI_PROVIDER, privilegeType, object, collection)) {
                throw new AccessDeniedException();
            }
        } catch (PrivilegeException e) {
            LOG.warn("Failed to check action[{}] on AI PROVIDER {}", privilegeType, provider.getName(), e);
            throw new AccessDeniedException();
        }
    }

    @Override
    public void checkAIProviderAction(ConnectContext context, String providerName, PrivilegeType privilegeType)
            throws AccessDeniedException {
        AIProvider provider = GlobalStateMgr.getCurrentState().getAIProviderMgr().getProvider(providerName);
        if (provider == null) {
            return;
        }
        checkAIProviderAction(context, provider, privilegeType);
    }

    @Override
    public void checkAnyActionOnAIProvider(ConnectContext context, String providerName)
            throws AccessDeniedException {
        AIProvider provider = GlobalStateMgr.getCurrentState().getAIProviderMgr().getProvider(providerName);
        if (provider == null) {
            return;
        }
        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        try {
            PrivilegeCollectionV2 collection = manager.mergePrivilegeCollection(
                    context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds());
            PEntryObject object = new AIProviderPEntryObject(provider.getId());
            if (!manager.provider.searchAnyActionOnObject(ObjectType.AI_PROVIDER, object, collection)) {
                throw new AccessDeniedException();
            }
        } catch (PrivilegeException e) {
            LOG.warn("Failed to check any action on AI PROVIDER {}", provider.getName(), e);
            throw new AccessDeniedException();
        }
    }

    @Override
    public void checkUserAction(ConnectContext context, UserIdentity impersonateUser,
                                PrivilegeType privilegeType) throws AccessDeniedException {
        if (!privilegeType.equals(PrivilegeType.IMPERSONATE)) {
            throw new AccessDeniedException();
        }

        AuthorizationMgr authorizationManager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        if (!authorizationManager.canExecuteAs(context, impersonateUser)) {
            throw new AccessDeniedException();
        }
    }

    @Override
    public void checkCatalogAction(ConnectContext context, String catalogName, PrivilegeType privilegeType)
            throws AccessDeniedException {
        checkObjectTypeAction(context, privilegeType, ObjectType.CATALOG,
                Collections.singletonList(catalogName));
    }

    @Override
    public void checkAnyActionOnCatalog(ConnectContext context, String catalogName)
            throws AccessDeniedException {
        checkAnyActionOnObject(context, ObjectType.CATALOG, Collections.singletonList(catalogName));
    }

    @Override
    public void checkDbAction(ConnectContext context, String catalogName, String db,
                              PrivilegeType privilegeType) throws AccessDeniedException {
        String catalog = catalogName == null ? InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME : catalogName;
        checkObjectTypeAction(context, privilegeType, ObjectType.DATABASE,
                Arrays.asList(catalog, db));
    }

    @Override
    public void checkAnyActionOnDb(ConnectContext context, String catalogName, String db)
            throws AccessDeniedException {
        checkAnyActionOnObject(context, ObjectType.DATABASE, Arrays.asList(catalogName, db));
    }

    @Override
    public void checkTableAction(ConnectContext context, TableName tableName, PrivilegeType privilegeType)
            throws AccessDeniedException {
        // An unqualified table reference can reach this check with a null catalog and/or db (for example a
        // table over an external catalog whose catalog/database was not resolved onto the TableName). Fall
        // back to the session's current catalog and database so the privilege check runs against the objects
        // the unqualified name actually resolves to. Keep the check fail-closed: if the db is still not
        // available the privilege check throws rather than letting a null db flow downstream.
        String catalog = tableName.getCatalog() != null ? tableName.getCatalog() : context.getCurrentCatalog();
        String db = tableName.getDb() != null ? tableName.getDb() : context.getDatabase();
        Preconditions.checkNotNull(db);

        checkObjectTypeAction(context, privilegeType, ObjectType.TABLE,
                Arrays.asList(catalog, db, tableName.getTbl()));
    }

    @Override
    public void checkAnyActionOnTable(ConnectContext context, TableName tableName)
            throws AccessDeniedException {
        String catalog = tableName.getCatalog() == null ? InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME : tableName.getCatalog();
        Preconditions.checkNotNull(tableName.getDb());

        checkAnyActionOnObject(context, ObjectType.TABLE, Lists.newArrayList(catalog, tableName.getDb(), tableName.getTbl()));
    }

    @Override
    public void checkAnyActionOnAnyTable(ConnectContext context, String catalog, String db)
            throws AccessDeniedException {
        checkAnyActionOnTable(context, new TableName(catalog, db, "*"));
    }

    @Override
    public void checkViewAction(ConnectContext context, TableName tableName, PrivilegeType privilegeType)
            throws AccessDeniedException {
        checkObjectTypeAction(context, privilegeType, ObjectType.VIEW,
                Arrays.asList(tableName.getDb(), tableName.getTbl()));
    }

    @Override
    public void checkAnyActionOnView(ConnectContext context, TableName tableName)
            throws AccessDeniedException {
        checkAnyActionOnObject(context, ObjectType.VIEW, Lists.newArrayList(tableName.getDb(), tableName.getTbl()));
    }

    @Override
    public void checkAnyActionOnAnyView(ConnectContext context, String db) throws AccessDeniedException {
        checkAnyActionOnView(context, new TableName(db, "*"));
    }

    @Override
    public void checkMaterializedViewAction(ConnectContext context, TableName tableName,
                                            PrivilegeType privilegeType) throws AccessDeniedException {
        checkObjectTypeAction(context, privilegeType,
                ObjectType.MATERIALIZED_VIEW,
                Arrays.asList(tableName.getDb(), tableName.getTbl()));
    }

    @Override
    public void checkAnyActionOnMaterializedView(ConnectContext context, TableName tableName)
            throws AccessDeniedException {
        checkAnyActionOnObject(context, ObjectType.MATERIALIZED_VIEW, Arrays.asList(tableName.getDb(), tableName.getTbl()));
    }

    @Override
    public void checkAnyActionOnAnyMaterializedView(ConnectContext context, String db)
            throws AccessDeniedException {
        checkAnyActionOnMaterializedView(context, new TableName(db, "*"));
    }

    @Override
    public void checkFunctionAction(ConnectContext context, Database database, Function function,
                                    PrivilegeType privilegeType) throws AccessDeniedException {
        checkFunctionAction(context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds(),
                ObjectType.FUNCTION, database.getId(), function, privilegeType);
    }

    @Override
    public void checkAnyActionOnFunction(ConnectContext context, String database, Function function)
            throws AccessDeniedException {
        checkAnyActionOnFunctionObject(context, ObjectType.FUNCTION, database, function);
    }

    @Override
    public void checkAnyActionOnAnyFunction(ConnectContext context, String database)
            throws AccessDeniedException {
        checkAnyActionOnFunctionObject(context, ObjectType.FUNCTION, database, null);
    }

    @Override
    public void checkGlobalFunctionAction(ConnectContext context, Function function,
                                          PrivilegeType privilegeType) throws AccessDeniedException {
        checkFunctionAction(context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds(),
                ObjectType.GLOBAL_FUNCTION, PrivilegeBuiltinConstants.GLOBAL_FUNCTION_DEFAULT_DATABASE_ID, function,
                privilegeType);
    }

    @Override
    public void checkAnyActionOnGlobalFunction(ConnectContext context, Function function)
            throws AccessDeniedException {
        checkAnyActionOnFunctionObject(context, ObjectType.GLOBAL_FUNCTION, null, function);
    }

    @Override
    public void checkActionInDb(ConnectContext context, String db, PrivilegeType privilegeType)
            throws AccessDeniedException {
        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        try {
            PrivilegeCollectionV2 collection = manager.mergePrivilegeCollection(context.getCurrentUserIdentity(),
                    context.getGroups(), context.getCurrentRoleIds());
            // 1. check for specified action on any table in this db
            if (manager.provider.isAvailablePrivType(ObjectType.TABLE, privilegeType)) {
                PEntryObject allTableInDbObject = manager.provider.generateObject(
                        ObjectType.TABLE,
                        Lists.newArrayList(db, "*"));
                if (manager.provider.searchActionOnObject(ObjectType.TABLE, allTableInDbObject, collection, privilegeType)) {
                    return;
                }
            }

            // 2. check for specified action on any view in this db
            if (manager.provider.isAvailablePrivType(ObjectType.VIEW, privilegeType)) {
                PEntryObject allViewInDbObject = manager.provider.generateObject(
                        ObjectType.VIEW,
                        Lists.newArrayList(db, "*"));
                if (manager.provider.searchActionOnObject(ObjectType.VIEW, allViewInDbObject, collection, privilegeType)) {
                    return;
                }
            }

            // 3. check for specified action on any mv in this db
            if (manager.provider.isAvailablePrivType(ObjectType.MATERIALIZED_VIEW, privilegeType)) {
                PEntryObject allMvInDbObject = manager.provider.generateObject(
                        ObjectType.MATERIALIZED_VIEW,
                        Lists.newArrayList(db, "*"));
                if (manager.provider.searchActionOnObject(
                        ObjectType.MATERIALIZED_VIEW, allMvInDbObject, collection, privilegeType)) {
                    return;
                }
            }
            throw new AccessDeniedException();
        } catch (PrivObjNotFoundException e) {
            LOG.info("Object not found when checking action {} in database {}, message: {}",
                    privilegeType, db, e.getMessage());
        } catch (PrivilegeException e) {
            LOG.warn("caught exception when checking action {} in db {}", privilegeType, db, e);
            throw new AccessDeniedException();
        }
    }

    @Override
    public void checkResourceAction(ConnectContext context, String name, PrivilegeType privilegeType)
            throws AccessDeniedException {
        checkObjectTypeAction(context, privilegeType, ObjectType.RESOURCE,
                Collections.singletonList(name));
    }

    @Override
    public void checkAnyActionOnResource(ConnectContext context, String name) throws AccessDeniedException {
        checkAnyActionOnObject(context, ObjectType.RESOURCE, Collections.singletonList(name));
    }

    @Override
    public void checkResourceGroupAction(ConnectContext context, String name, PrivilegeType privilegeType)
            throws AccessDeniedException {
        checkObjectTypeAction(context, privilegeType,
                ObjectType.RESOURCE_GROUP, Collections.singletonList(name));
    }

    @Override
    public void checkPipeAction(ConnectContext context, PipeName name, PrivilegeType privilegeType)
            throws AccessDeniedException {
        checkObjectTypeAction(context, privilegeType, ObjectType.PIPE,
                Lists.newArrayList(name.getDbName(), name.getPipeName()));
    }

    @Override
    public void checkAnyActionOnPipe(ConnectContext context, PipeName name)
            throws AccessDeniedException {
        checkAnyActionOnObject(context, ObjectType.PIPE, Lists.newArrayList(name.getDbName(), name.getPipeName()));
    }

    @Override
    public void checkStorageVolumeAction(ConnectContext context, String storageVolume,
                                         PrivilegeType privilegeType) throws AccessDeniedException {
        checkObjectTypeAction(context,
                privilegeType, ObjectType.STORAGE_VOLUME, Collections.singletonList(storageVolume));
    }

    @Override
    public void checkAnyActionOnStorageVolume(ConnectContext context, String storageVolume)
            throws AccessDeniedException {
        checkAnyActionOnObject(context, ObjectType.STORAGE_VOLUME, Collections.singletonList(storageVolume));
    }

    @Override
    public void withGrantOption(ConnectContext context, ObjectType type, List<PrivilegeType> wants,
                                List<PEntryObject> objects) throws AccessDeniedException {
        AuthorizationMgr authorizationManager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        if (!authorizationManager.allowGrant(context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds(),
                type, wants, objects)) {
            throw new AccessDeniedException();
        }
    }

    /**
     * Check whether current user has any privilege action on Function
     */

    private void checkFunctionAction(UserIdentity currentUser, Set<String> groups, Set<Long> roleIds, ObjectType objectType,
                                     long databaseId,
                                     Function function, PrivilegeType privilegeType) throws AccessDeniedException {
        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        try {
            PrivilegeCollectionV2 collection = manager.mergePrivilegeCollection(currentUser, groups, roleIds);
            PEntryObject object = manager.provider.generateFunctionObject(objectType, databaseId, function.getFunctionId());
            boolean checkResult = manager.provider.check(objectType, privilegeType, object, collection);
            if (!checkResult) {
                throw new AccessDeniedException();
            }
        } catch (PrivObjNotFoundException e) {
            LOG.info("Object not found when checking action[{}] on {} {}, message: {}",
                    privilegeType, objectType.name().replace("_", " "),
                    function.getSignature(), e.getMessage());
        } catch (PrivilegeException e) {
            LOG.warn("caught exception when checking action[{}] on {} {}",
                    privilegeType, objectType.name().replace("_", " "),
                    function.getSignature(), e);
            throw new AccessDeniedException();
        }
    }

    protected static void checkObjectTypeAction(ConnectContext context, PrivilegeType privilegeType,
                                                ObjectType objectType, List<String> objectTokens) throws AccessDeniedException {
        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        try {
            PrivilegeCollectionV2 collection = manager.mergePrivilegeCollection(
                    context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds());
            boolean checkResult = manager.checkAction(collection, objectType, privilegeType, objectTokens);
            if (!checkResult) {
                throw new AccessDeniedException();
            }
        } catch (PrivObjNotFoundException e) {
            LOG.info("Object not found when checking action[{}] on {} {}, message: {}",
                    privilegeType, objectType.name().replace("_", " "),
                    getFullyQualifiedNameFromListAllowNull(objectTokens), e.getMessage());
        } catch (PrivilegeException e) {
            LOG.warn("caught exception when checking action[{}] on {} {}",
                    privilegeType, objectType.name().replace("_", " "),
                    getFullyQualifiedNameFromListAllowNull(objectTokens), e);
            throw new AccessDeniedException();
        }
    }

    private static String getFullyQualifiedNameFromListAllowNull(List<String> objectTokens) {
        if (objectTokens == null) {
            return "";
        }
        return objectTokens.stream()
                .map(e -> e == null ? "null" : e)
                .collect(Collectors.joining("."));
    }

    protected static void checkAnyActionOnObject(ConnectContext context, ObjectType objectType,
                                                 List<String> objectTokens) throws AccessDeniedException {
        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        try {
            PrivilegeCollectionV2 collection = manager.mergePrivilegeCollection(
                    context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds());
            PEntryObject pEntryObject = manager.provider.generateObject(objectType, objectTokens);
            boolean checkResult = manager.provider.searchAnyActionOnObject(objectType, pEntryObject, collection);
            if (!checkResult) {
                throw new AccessDeniedException();
            }
        } catch (PrivObjNotFoundException e) {
            LOG.debug("Object not found when checking any action on {} {}, message: {}",
                    objectType.name(), getFullyQualifiedNameFromListAllowNull(objectTokens), e.getMessage());
        } catch (PrivilegeException e) {
            LOG.warn("caught exception when checking any action on {} {}",
                    objectType.name(), getFullyQualifiedNameFromListAllowNull(objectTokens), e);
            throw new AccessDeniedException();
        }
    }

    private static void checkAnyActionOnFunctionObject(ConnectContext context,
                                                       ObjectType objectType,
                                                       String dbName, Function function) throws AccessDeniedException {
        // database == null means global function
        long databaseId;
        if (dbName == null) {
            databaseId = PrivilegeBuiltinConstants.GLOBAL_FUNCTION_DEFAULT_DATABASE_ID;
        } else {
            Database database = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getDb(context, InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME, dbName);
            if (database == null) {
                ErrorReport.reportSemanticException(ErrorCode.ERR_BAD_DB_ERROR, dbName);
            }
            databaseId = database.getId();
        }

        long functionId;
        if (function == null) {
            functionId = PrivilegeBuiltinConstants.ALL_FUNCTIONS_ID;
        } else {
            functionId = function.getFunctionId();
        }

        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        try {
            PrivilegeCollectionV2 collection = manager.mergePrivilegeCollection(
                    context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds());
            PEntryObject pEntryObject = manager.provider.generateFunctionObject(objectType, databaseId, functionId);
            boolean checkResult = manager.provider.searchAnyActionOnObject(objectType, pEntryObject, collection);
            if (!checkResult) {
                throw new AccessDeniedException();
            }
        } catch (PrivObjNotFoundException e) {
            LOG.info("Object not found when checking any action on {} {}, message: {}",
                    objectType.name(), functionId, e.getMessage());
        } catch (PrivilegeException e) {
            LOG.warn("caught exception when checking any action on {} {}",
                    objectType.name(), functionId, e);
            throw new AccessDeniedException();
        }
    }

    @Override
    public void checkWarehouseAction(ConnectContext context, String name, PrivilegeType privilegeType)
            throws AccessDeniedException {
        checkObjectTypeAction(context, privilegeType, ObjectType.WAREHOUSE,
                Collections.singletonList(name));
    }

    @Override
    public void checkAnyActionOnWarehouse(ConnectContext context, String name) throws AccessDeniedException {
        checkAnyActionOnObject(context, ObjectType.WAREHOUSE, Collections.singletonList(name));
    }

    /**
     * Built-in row access policy for the {@code _statistics_.rejected_records}
     * system table. Delegates to
     * {@link RejectedRecordsRowAccessPolicy} so the same rules apply
     * regardless of whether the cluster runs the native access controller,
     * Ranger-StarRocks, or Ranger-Hive. Returns {@code null} for tables
     * that are not the system table so user-defined RLS is unaffected.
     *
     * <p>{@link #checkTableAction} and {@link #checkMaterializedViewAction} look the object up by name and return
     * without a verdict when it is not found, so the policy confirms each grant they let through on the table or
     * materialized view the policy enumerated, by its ids.
     */
    @Override
    public Expr getRowAccessPolicy(ConnectContext currentUser, TableName tableName) {
        if (!RejectedRecordsRowAccessPolicy.matches(tableName)) {
            return null;
        }
        return RejectedRecordsRowAccessPolicy.buildPolicy(currentUser, tableName,
                (context, db, table) -> checkActionByIds(context, db, table, PrivilegeType.SELECT));
    }

    /**
     * Throws unless the current user of {@code context} holds {@code privilegeType} on {@code table} of {@code db}:
     * the MATERIALIZED VIEW privilege for a materialized view, the TABLE privilege otherwise. Unlike
     * {@link #checkTableAction} and {@link #checkMaterializedViewAction}, nothing is looked up by name: a table that
     * is gone gets a verdict too. Package-private for tests.
     */
    static void checkActionByIds(ConnectContext context, Database db, Table table, PrivilegeType privilegeType)
            throws AccessDeniedException {
        ObjectType type = table.isMaterializedView() ? ObjectType.MATERIALIZED_VIEW : ObjectType.TABLE;
        PEntryObject object = table.isMaterializedView()
                ? new MaterializedViewPEntryObject(db.getUUID(), table.getUUID())
                : new TablePEntryObject(db.getUUID(), table.getUUID());
        AuthorizationMgr manager = GlobalStateMgr.getCurrentState().getAuthorizationMgr();
        try {
            PrivilegeCollectionV2 collection = manager.mergePrivilegeCollection(
                    context.getCurrentUserIdentity(), context.getGroups(), context.getCurrentRoleIds());
            if (!manager.provider.check(type, privilegeType, object, collection)) {
                throw new AccessDeniedException();
            }
        } catch (PrivilegeException e) {
            LOG.warn("caught exception when checking action[{}] on {} {}.{}",
                    privilegeType, type, db.getFullName(), table.getName(), e);
            throw new AccessDeniedException();
        }
    }
}
