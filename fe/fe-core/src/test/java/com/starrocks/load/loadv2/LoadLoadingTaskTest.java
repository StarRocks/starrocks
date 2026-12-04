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

package com.starrocks.load.loadv2;

import com.starrocks.alter.reshard.presplit.LoadKind;
import com.starrocks.alter.reshard.presplit.PreSplitProfile;
import com.starrocks.catalog.CatalogIdGenerator;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.LoadException;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.VariableMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.LoadPlanner;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.transaction.GlobalTransactionMgr;
import com.starrocks.transaction.TransactionState;
import mockit.Expectations;
import mockit.Injectable;
import mockit.Mock;
import mockit.MockUp;
import mockit.Mocked;
import mockit.Verifications;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertNotNull;

public class LoadLoadingTaskTest {
    @Injectable
    private ConnectContext connectContext;

    private VariableMgr variableMgr = new VariableMgr();

    @Test
    public void testBuilder(
            @Mocked GlobalStateMgr globalStateMgr) {

        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getNextId();
                result = 1;
                times = 1;
            }};

        // json options
        LoadJob.JSONOptions jsonOptions = new LoadJob.JSONOptions();
        jsonOptions.jsonRoot = "\"$.data\"";
        jsonOptions.jsonPaths = "[\"$.key1\"]";
        jsonOptions.stripOuterArray = true;

        LoadLoadingTask task = new LoadLoadingTask.Builder()
                .setJSONOptions(jsonOptions)
                .build();


        LoadJob.JSONOptions realJSONOptions =  Deencapsulation.getField(task, "jsonOptions");
        Assertions.assertEquals(jsonOptions, realJSONOptions);
    }

    @Test
    public void testBuildTopLevelProfile(@Mocked GlobalStateMgr globalStateMgr,
                                          @Mocked GlobalTransactionMgr globalTransactionMgr,
                                          @Mocked TransactionState transactionState) {
        new Expectations() {
            {
                GlobalStateMgr.getCurrentState().getNextId();
                result = 1;
                connectContext.getSessionVariable();
                result = new SessionVariable();
                connectContext.getQualifiedUser();
                result = "test_user";
                connectContext.getDatabase();
                result = "test_db";

                GlobalStateMgr.getCurrentState();
                result = globalStateMgr;

                globalStateMgr.getVariableMgr();
                minTimes = 0;
                result = variableMgr;
            }
        };

        // Call the method under test
        Database database = new Database(10000L, "test");
        OlapTable olapTable = new OlapTable(10001L, "tbl", null, KeysType.AGG_KEYS, null, null);
        LoadStmt stmt = new LoadStmt(null, null, new BrokerDesc(null), null, null);
        PreSplitProfile preSplitProfile = new PreSplitProfile();
        try (PreSplitProfile.Scope ignored =
                     PreSplitProfile.startAttempt(preSplitProfile, LoadKind.BROKER_LOAD)) {
            // A completed attempt is enough to make the diagnostic node visible.
        }
        LoadLoadingTask loadLoadingTask = new LoadLoadingTask.Builder().setDb(database).setLoadStmt(stmt)
                .setTable(olapTable).setContext(connectContext).setPreSplitProfile(preSplitProfile)
                .setOriginStmt(new OriginStatementInfo("")).build();
        RuntimeProfile profile = loadLoadingTask.buildRunningTopLevelProfile();
        // Perform assertions to verify the behavior
        assertNotNull(profile, "Profile should not be null");
        assertNotNull(profile.getChild(PreSplitProfile.PROFILE_NAME));

        profile = loadLoadingTask.buildFinishedTopLevelProfile();
        // Perform assertions to verify the behavior
        assertNotNull(profile, "Profile should not be null");

        new Expectations() {
            {
                connectContext.getPreSplitProfile();
                result = preSplitProfile;
            }
        };
        LoadLoadingTask contextBackedTask = new LoadLoadingTask.Builder().setDb(database).setLoadStmt(stmt)
                .setTable(olapTable).setContext(connectContext)
                .setOriginStmt(new OriginStatementInfo("")).build();
        RuntimeProfile contextBackedProfile = contextBackedTask.buildRunningTopLevelProfile();
        assertNotNull(contextBackedProfile.getChild(PreSplitProfile.PROFILE_NAME),
                "legacy/context-backed tasks must attach the same diagnostic node");
    }

    @Test
    public void testExecuteTaskWhenMetaDropped(@Mocked CatalogIdGenerator idGenerator) {
        new Expectations() {
            {
                idGenerator.getNextId();
                result = 1;
                times = 1;
            }};

        Database database = new Database(10000L, "test");
        OlapTable olapTable = new OlapTable(10001L, "tbl", null, KeysType.AGG_KEYS, null, null);
        LoadLoadingTask loadLoadingTask =
                new LoadLoadingTask.Builder().setDb(database).setTable(olapTable).setContext(ConnectContext.build()).build();

        // database not exist
        boolean exceptionThrown = false;
        try {
            loadLoadingTask.executeTask();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof LoadException);
            exceptionThrown = true;
        }

        Assertions.assertTrue(exceptionThrown);

        // table not exist
        exceptionThrown = false;
        GlobalStateMgr.getCurrentState().getLocalMetastore().unprotectCreateDb(database);
        try {
            loadLoadingTask.executeTask();
        } catch (Exception e) {
            Assertions.assertTrue(e instanceof LoadException);
            exceptionThrown = true;
        }
        Assertions.assertTrue(exceptionThrown);
    }

    @Test
    public void testExecuteTask(@Mocked CatalogIdGenerator idGenerator) {
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setTimeZone("UTC");
        new Expectations() {
            {
                idGenerator.getNextId();
                result = 1;
                connectContext.getQualifiedUser();
                result = "test_user";
                connectContext.getSessionVariable();
                result = sessionVariable;
            }};

        Database database = new Database(10000L, "test");
        OlapTable olapTable = new OlapTable(10001L, "tbl", null, KeysType.AGG_KEYS, null, null);
        connectContext.setStartTime();
        // BrokerLoadJob always sets the compute resource; LoadPlanner needs it to resolve adaptive sink DOP.
        LoadLoadingTask loadLoadingTask = new LoadLoadingTask.Builder().setLoadId(new TUniqueId(2, 3))
                .setContext(connectContext).setDb(database).setTable(olapTable).setCallback(new BrokerLoadJob())
                .setComputeResource(WarehouseManager.DEFAULT_RESOURCE).build();

        boolean exceptionThrown = false;
        GlobalStateMgr.getCurrentState().getLocalMetastore().unprotectCreateDb(database);
        database.registerTableUnlocked(olapTable);
        try {
            loadLoadingTask.prepare();
        } catch (Exception e) {
        }

        try {
            loadLoadingTask.executeTask();
        } catch (Exception e) {
            exceptionThrown = true;
        }
        Assertions.assertTrue(exceptionThrown);
    }

    @Test
    public void testTaskOfReplacedAttemptDoesNotStart(@Mocked CatalogIdGenerator idGenerator,
                                                      @Mocked DefaultCoordinator coordinator) throws Exception {
        // A retry of the job unregisters the tasks of the replaced attempt and cancels their registered
        // coordinators. A task that starts after that must stop once its coordinator is registered, before it
        // dispatches anything: nothing would cancel it. The load profile is on: a rejected task has no execution
        // profile to collect, and must still unregister its coordinator.
        new Expectations() {
            {
                idGenerator.getNextId();
                result = 1;
            }
        };
        new MockUp<DefaultCoordinator.Factory>() {
            @Mock
            public DefaultCoordinator createBrokerLoadScheduler(LoadPlanner loadPlanner) {
                return coordinator;
            }
        };
        Database database = new Database(10002L, "test_attempt");
        OlapTable olapTable = new OlapTable(10003L, "tbl", null, KeysType.AGG_KEYS, null, null);
        GlobalStateMgr.getCurrentState().getLocalMetastore().unprotectCreateDb(database);
        database.registerTableUnlocked(olapTable);
        BrokerLoadJob job = new BrokerLoadJob();
        TUniqueId loadId = new TUniqueId(4, 5);
        ConnectContext loadContext = ConnectContext.build();
        loadContext.getSessionVariable().setEnableProfile(true);
        LoadLoadingTask task = new LoadLoadingTask.Builder().setLoadId(loadId).setContext(loadContext)
                .setDb(database).setTable(olapTable).setCallback(job)
                .setJobDeadlineMs(System.currentTimeMillis() + 600_000L).build();
        Deencapsulation.setField(task, "loadPlanner", Mockito.mock(LoadPlanner.class));

        // The task is not registered in the job: a retry replaced its attempt.
        LoadException stale = Assertions.assertThrows(LoadException.class, task::executeTask);
        Assertions.assertTrue(stale.getMessage().contains("previous attempt"), stale.getMessage());
        Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(loadId));
        new Verifications() {
            {
                coordinator.exec();
                times = 0;
                coordinator.buildQueryProfile(anyBoolean);
                times = 0;
            }
        };

        // Control: the same task, registered in the job, dispatches.
        Map<Long, LoadTask> idToTasks = Deencapsulation.getField(job, "idToTasks");
        idToTasks.put(task.getSignature(), task);
        Assertions.assertThrows(Exception.class, task::executeTask);
        new Verifications() {
            {
                coordinator.exec();
                times = 1;
            }
        };
        // Collecting the profile of the stubbed plan fails; the coordinator is unregistered all the same.
        Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(loadId));
    }
}
