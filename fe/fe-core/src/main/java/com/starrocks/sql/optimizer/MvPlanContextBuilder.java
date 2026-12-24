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

package com.starrocks.sql.optimizer;

import com.google.common.collect.Lists;
import com.starrocks.authentication.AuthenticationMgr;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvPlanContext;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.common.Config;
import com.starrocks.qe.ConnectContext;
<<<<<<< HEAD
=======
import com.starrocks.scheduler.Task;
import com.starrocks.scheduler.TaskBuilder;
import com.starrocks.scheduler.TaskRun;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.CreateSyncMVStmtAnalyzer;
>>>>>>> f7b9737 ([BugFix] Set maintenance user when building MV plan cache to fix global UDF NPE (#76826))
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

public class MvPlanContextBuilder {
    private static final Logger LOG = LogManager.getLogger(MvPlanContextBuilder.class);

    /**
     * Get plan context for the given materialized view.
     * @param mv
     * @param isThrowException: whether to throw exception when failed to build plan context:
     *                        - when in altering table, we want to throw exception to fail the alter table operation
     *                        - when in generating mv plan, we want to ignore the exception and continue the query
     */
    public static List<MvPlanContext> getPlanContext(MaterializedView mv,
                                                     boolean isThrowException) {
        // build mv query logical plan
        MaterializedViewOptimizer mvOptimizer = new MaterializedViewOptimizer();

        // If the caller is not from query (eg. background schema change thread), set thread local info to avoid
        // NPE in the planning.
        ConnectContext connectContext = ConnectContext.get() == null ? new ConnectContext() : ConnectContext.get();

        List<MvPlanContext> results = Lists.newArrayList();
<<<<<<< HEAD
        try (var guard = connectContext.bindScope()) {
=======
        ConnectContext.ContextScope scope = ConnectContext.enterOnlyReadIcebergCacheScope(ConnectContext.get());
        // The plan of a synchronous MV is built in the fixed context of its definition, so the session that
        // happens to build it does not change it.
        ConnectContext connectContext = mv.getRefreshScheme().isSync()
                ? CreateSyncMVStmtAnalyzer.buildDefinitionContext(mv.getIndexMetaByMetaId(mv.getBaseIndexMetaId()),
                        scope.getContext())
                : scope.getContext();
        if (!mv.getRefreshScheme().isSync() && connectContext.getCurrentUserIdentity() == null) {
            switchMvMaintenanceUser(connectContext, mv);
        }

        try (scope; var guard = connectContext.bindScope()) {
>>>>>>> f7b9737 ([BugFix] Set maintenance user when building MV plan cache to fix global UDF NPE (#76826))
            Optional.ofNullable(doGetOptimizePlan(() -> mvOptimizer.optimize(mv, connectContext), isThrowException))
                    .map(results::add);

            if (mv.getBaseTables().stream().anyMatch(table -> table.isView())) {
                Optional.ofNullable(doGetOptimizePlan(() -> mvOptimizer.optimize(mv, connectContext, false, true),
                                isThrowException))
                        .map(results::add);
            }
        }
        return results;
    }

    private static MvPlanContext doGetOptimizePlan(Supplier<MvPlanContext> supplier,
                                                   boolean isThrowException) {
        try {
            return supplier.get();
        } catch (Exception e) {
            // ignore
            LOG.warn("Failed to build mv plan context", e);
            if (isThrowException) {
                throw e;
            }
        }
        return null;
    }

    /**
     * On a background thread (the mv-plan-cache pool) the context has no user, and analyzing a MV that calls a UDF
     * checks the UDF's privilege against it. Build the plan as the identity the MV's refresh runs as (see
     * {@link TaskRun#switchToRunAsUser}), so it is authorized the same way. A refresh task not registered yet
     * (while the MV is created or the FE starts) leaves no creator to use, and the plan is built as ROOT.
     */
    private static void switchMvMaintenanceUser(ConnectContext connectContext, MaterializedView mv) {
        String owner = "MV " + mv.getName() + " plan build";
        Task task = GlobalStateMgr.getCurrentState().getTaskManager().getTask(TaskBuilder.getMvTaskName(mv.getId()));
        UserIdentity creatorIdentity = task == null ? null : task.getUserIdentity();
        String creator = task == null ? null
                : task.getCreateUser() != null ? task.getCreateUser()
                : creatorIdentity != null ? creatorIdentity.getUser() : null;
        if (creator == null) {
            if (Config.mv_use_creator_based_authorization) {
                LOG.warn("{}: the creator of its refresh task is unknown, building the plan as root", owner);
            }
            TaskRun.switchToRunAsUser(connectContext, AuthenticationMgr.ROOT_USER, UserIdentity.ROOT, owner);
            return;
        }
        TaskRun.switchToRunAsUser(connectContext, creator, creatorIdentity, owner);
    }
}
