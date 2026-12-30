// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.journal;

import com.starrocks.common.Pair;
import com.starrocks.common.io.DataOutputBuffer;

import java.util.List;
import java.util.function.BooleanSupplier;

public interface Journal {

    // Open the journal environment
    void open() throws InterruptedException, JournalException;

    // Roll Edit file or database
    void rollJournal(long journalId) throws JournalException;

    // Get the newest journal id 
    long getMaxJournalId();

    // Get the newest journal id that is committed on this node. getMaxJournalId() may count a journal that is still being
    // written and can be aborted.
    default long getLastCommittedJournalId() throws JournalException {
        return getMaxJournalId();
    }

    // Whether this node, which is not the leader, has received every journal that it knew the leader had committed when this
    // was called for the first time.
    default boolean hasReceivedLeaderJournals() {
        return true;
    }

    // Return (oldest journal id, newest journal id).
    default Pair<Long, Long> getJournalIdRange() {
        List<Long> databaseNames = getDatabaseNames();
        long minJournalId = databaseNames == null || databaseNames.isEmpty() ? -1L : databaseNames.get(0);
        return Pair.create(minJournalId, getMaxJournalId());
    }

    // Close the environment
    void close();

    // Get all the journals whose id: fromKey <= id <= toKey
    // toKey = -1 means toKey = Long.Max_Value
    JournalCursor read(long fromKey, long toKey)
            throws JournalException, JournalInconsistentException, InterruptedException;

    // Delete journals whose max id is less than deleteToJournalId
    void deleteJournals(long deleteJournalToId);

    default long deleteJournalsAndGetMinJournalId(long deleteJournalToId) {
        deleteJournals(deleteJournalToId);
        List<Long> databaseNames = getDatabaseNames();
        return databaseNames == null || databaseNames.isEmpty() ? -1L : databaseNames.get(0);
    }

    // Current db's min journal id - 1
    long getFinalizedJournalId();

    // Get all the dbs' name
    List<Long> getDatabaseNames();

    // only support batch write
    // start batch write
    void batchWriteBegin() throws InterruptedException, JournalException;

    // append buffer to current batch
    void batchWriteAppend(long journalId, DataOutputBuffer buffer) throws InterruptedException, JournalException;

    // persist current batch
    void batchWriteCommit() throws InterruptedException, JournalException;

    default void batchWriteCommit(BooleanSupplier shouldRetry) throws InterruptedException, JournalException {
        batchWriteCommit();
    }

    // abort current batch
    void batchWriteAbort() throws InterruptedException, JournalException;

    String getPrefix();
}
