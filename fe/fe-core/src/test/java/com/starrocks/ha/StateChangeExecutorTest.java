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


package com.starrocks.ha;

import com.starrocks.common.Config;
import com.starrocks.server.GlobalStateMgr;
import mockit.Mock;
import mockit.MockUp;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class StateChangeExecutorTest {
    private static final Logger LOG = LogManager.getLogger(StateChangeExecutorTest.class);

    private class StateChangeExecutionTest implements StateChangeExecution {
        private final CountDownLatch transferred = new CountDownLatch(1);
        private FrontendNodeType type;
        private int leaderTransfers;
        private int nonLeaderTransfers;

        @Override
        public void transferToLeader() {
            type = FrontendNodeType.LEADER;
            leaderTransfers++;
            transferred.countDown();
        }

        @Override
        public void transferToNonLeader(FrontendNodeType newType) {
            type = newType;
            nonLeaderTransfers++;
            transferred.countDown();
        }

        public FrontendNodeType getType() {
            return type;
        }

        public void setType(FrontendNodeType newType) {
            type = newType;
        }
    }

    private void runOne(String name, FrontendNodeType oldType, FrontendNodeType newType) throws InterruptedException {
        StateChangeExecutionTest execution = new StateChangeExecutionTest();
        execution.setType(oldType);
        Assertions.assertEquals(oldType, execution.getType());

        new MockUp<GlobalStateMgr>() {
            @Mock
            public FrontendNodeType getFeType() {
                LOG.info("{}: get mock fe type {}.", name, oldType);
                return oldType;
            }
        };

        StateChangeExecutor executor = new StateChangeExecutor(name);
        executor.registerStateChangeExecution(execution);
        executor.start();

        try {
            LOG.info("{}: notify new type {}.", name, newType);
            executor.notifyNewFETypeTransfer(newType);
            Assertions.assertTrue(execution.transferred.await(5, TimeUnit.SECONDS), name + ": missing state change callback");
        } finally {
            executor.setStop();
            // Matching the mocked FE type lets runOneCycle return from its take loop. Interrupting it would exit the JVM.
            executor.notifyNewFETypeTransfer(oldType);
            executor.join(TimeUnit.SECONDS.toMillis(5));
            Assertions.assertFalse(executor.isAlive(), name + ": executor did not stop");
        }

        Assertions.assertEquals(newType, execution.getType(), name);
        boolean toLeader = newType == FrontendNodeType.LEADER;
        Assertions.assertEquals(toLeader ? 1 : 0, execution.leaderTransfers, name);
        Assertions.assertEquals(toLeader ? 0 : 1, execution.nonLeaderTransfers, name);
    }

    @Test
    public void testToggleGracefulLeaderTransfer() {
        new MockUp<System>() {
            @Mock
            public void exit(int status) {
                throw new SecurityException("exit " + status);
            }
        };
        StateChangeExecutor executor = new StateChangeExecutor();
        StateChangeExecutionTest execution = new StateChangeExecutionTest();
        executor.registerStateChangeExecution(execution);
        boolean original = Config.enable_graceful_leader_transfer;
        try {
            Config.enable_graceful_leader_transfer = false;
            executor.dispatchStateChange(FrontendNodeType.FOLLOWER, FrontendNodeType.LEADER);
            Assertions.assertEquals(FrontendNodeType.LEADER, execution.getType());
            for (FrontendNodeType target : List.of(
                    FrontendNodeType.FOLLOWER, FrontendNodeType.OBSERVER, FrontendNodeType.UNKNOWN)) {
                SecurityException exit = Assertions.assertThrows(SecurityException.class,
                        () -> executor.dispatchStateChange(FrontendNodeType.LEADER, target));
                Assertions.assertEquals("exit -1", exit.getMessage());
                Assertions.assertEquals(FrontendNodeType.LEADER, execution.getType());
            }
            Config.enable_graceful_leader_transfer = true;
            executor.dispatchStateChange(FrontendNodeType.LEADER, FrontendNodeType.FOLLOWER);
            Assertions.assertEquals(FrontendNodeType.FOLLOWER, execution.getType());
        } finally {
            Config.enable_graceful_leader_transfer = original;
        }
    }

    @Test
    public void testStateChangeExecutor() throws InterruptedException {
        // INIT -> LEADER
        runOne("StateChangeExecutor_initTOleader", FrontendNodeType.INIT, FrontendNodeType.LEADER);

        // INIT -> FOLLOWER
        runOne("StateChangeExecutor_initTOfollower", FrontendNodeType.INIT, FrontendNodeType.FOLLOWER);

        // UNKNOWN -> LEADER
        runOne("StateChangeExecutor_unknownTOleader", FrontendNodeType.UNKNOWN, FrontendNodeType.LEADER);

        // UNKNOWN -> FOLLOWER
        runOne("StateChangeExecutor_unknownTOfollower", FrontendNodeType.UNKNOWN, FrontendNodeType.FOLLOWER);

        // FOLLOWER -> LEADER
        runOne("StateChangeExecutor_followerTOleader", FrontendNodeType.FOLLOWER, FrontendNodeType.LEADER);

        // FOLLOWER -> UNKNOWN
        runOne("StateChangeExecutor_followerTOunknown", FrontendNodeType.FOLLOWER, FrontendNodeType.UNKNOWN);

        // OBSERVER -> UNKNOWN
        runOne("StateChangeExecutor_observerTOunknown", FrontendNodeType.OBSERVER, FrontendNodeType.UNKNOWN);

        // LEADER -> FOLLOWER
        runOne("StateChangeExecutor_leaderTOfollower", FrontendNodeType.LEADER, FrontendNodeType.FOLLOWER);
    }
}
