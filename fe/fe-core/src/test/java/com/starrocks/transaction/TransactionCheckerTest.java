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

package com.starrocks.transaction;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.FakeEditLog;
import com.starrocks.catalog.FakeGlobalStateMgr;
import com.starrocks.catalog.GlobalStateMgrTestUtil;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PhysicalPartition;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.server.GlobalStateMgr;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

public class TransactionCheckerTest {

    @ParameterizedTest
    @CsvSource({"ONE, 1", "MAJORITY, 2", "ALL, 3"})
    public void testFinishedOnlyWhenWriteQuorumReached(String writeQuorum, int required) throws Exception {
        new FakeEditLog();
        new FakeGlobalStateMgr();
        GlobalStateMgr globalStateMgr = GlobalStateMgrTestUtil.createTestState();
        Database db = globalStateMgr.getLocalMetastore().getDb(GlobalStateMgrTestUtil.testDbId1);
        OlapTable table = (OlapTable) db.getTable(GlobalStateMgrTestUtil.testTableId1);
        table.setWriteQuorum(writeQuorum);
        PhysicalPartition partition = table.getPartition(GlobalStateMgrTestUtil.testPartition1).getDefaultPhysicalPartition();
        // as for the partitions LocalMetastore creates
        assertNotEquals(partition.getParentId(), partition.getId());

        long version = partition.getVisibleVersion() + 1;
        TransactionState txn = new TransactionState(db.getId(), Lists.newArrayList(table.getId()), 1000L, "label",
                UUIDUtil.genTUniqueId(), TransactionState.LoadJobSourceType.FRONTEND,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, "localfe"), -1, 60 * 1000L);
        TableCommitInfo tableCommitInfo = new TableCommitInfo(table.getId());
        tableCommitInfo.addPartitionCommitInfo(new PartitionCommitInfo(partition.getId(), version, 0));
        txn.putIdToTableCommitInfo(table.getId(), tableCommitInfo);
        TransactionChecker checker = TransactionChecker.create(txn, db);

        long[] backendIds = {GlobalStateMgrTestUtil.testBackendId1, GlobalStateMgrTestUtil.testBackendId2,
                GlobalStateMgrTestUtil.testBackendId3};
        for (int published = 0; published <= backendIds.length; published++) {
            if (published > 0) {
                globalStateMgr.getTabletInvertedIndex()
                        .getReplica(GlobalStateMgrTestUtil.testTabletId1, backendIds[published - 1])
                        .updateVersion(version);
            }
            assertEquals(published >= required, checker.finished(new TxnFinishState()),
                    published + " of 3 replicas published");
        }
    }
}
