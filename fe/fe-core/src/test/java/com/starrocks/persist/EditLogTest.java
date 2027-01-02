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

package com.starrocks.persist;

import com.starrocks.common.io.DataOutputBuffer;
import com.starrocks.common.io.Text;
import com.starrocks.encryption.KeyMgr;
import com.starrocks.ha.FrontendNodeType;
import com.starrocks.journal.JournalEntity;
import com.starrocks.journal.JournalInconsistentException;
import com.starrocks.journal.JournalTask;
import com.starrocks.journal.JournalWriteException;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.proto.EncryptionAlgorithmPB;
import com.starrocks.proto.EncryptionKeyPB;
import com.starrocks.proto.EncryptionKeyTypePB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.NodeMgr;
import com.starrocks.system.Frontend;
import mockit.Expectations;
import mockit.Mocked;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

public class EditLogTest {
    public static final Logger LOG = LogManager.getLogger(EditLogTest.class);

    @BeforeEach
    public void setUp() {
        GlobalStateMgr.getCurrentState().setFrontendNodeType(FrontendNodeType.LEADER);
    }

    @Test
    public void testWaitForCommitThrowsOnAbort() {
        // A journal task aborted before it committed can never succeed, so waitForCommit unwinds immediately
        // with an (unchecked) EditLogException instead of retrying: a stale committer must not loop forever
        // pinning the locks it holds and stalling the follower's journal replay.
        JournalTask task = new JournalTask(System.nanoTime(), new DataOutputBuffer(), -1);
        task.markAbort(new JournalWriteException(JournalWriteException.Reason.WRITER_ABORTED, "writer sealed"));
        Assertions.assertThrows(EditLogException.class, () -> EditLog.waitForCommit(task));
    }

    @Test
    public void testtNormal() throws Exception {
        BlockingQueue<JournalTask> logQueue = new ArrayBlockingQueue<>(100);
        short threadNum = 20;
        List<Thread> allThreads = new ArrayList<>();
        for (short i = 0; i != threadNum; i++) {
            final short n = i;
            allThreads.add(new Thread(new Runnable() {
                @Override
                public void run() {
                    EditLog editLog = new EditLog(logQueue);
                    editLog.logEdit(n, new Text("111"));
                }
            }));
        }

        Thread consumer = new Thread(new Runnable() {
            @Override
            public void run() {
                for (int i = 0; i != threadNum; i++) {
                    try {
                        JournalTask task = logQueue.take();
                        task.markSucceed();
                    } catch (InterruptedException e) {
                        e.printStackTrace();
                    }
                }
            }
        });
        consumer.start();
        for (Thread producer : allThreads) {
            producer.start();
        }

        for (Thread producer : allThreads) {
            producer.join();
        }
        consumer.join();
        Assertions.assertEquals(0, logQueue.size());
    }

    private static long readErasedPartitionId(JournalTask task) throws Exception {
        DataOutputBuffer buffer = task.getBuffer();
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(buffer.getData(), 0, buffer.getLength()));
        Assertions.assertEquals(OperationType.OP_ERASE_PARTITION_V2, in.readShort());
        return GsonUtils.GSON.fromJson(Text.readString(in), ErasePartitionLog.class).getPartitionId();
    }

    @Test
    public void testLogErasePartitionsSubmitsAllBeforeWaiting() throws Exception {
        BlockingQueue<JournalTask> logQueue = new ArrayBlockingQueue<>(100);
        EditLog editLog = new EditLog(logQueue);
        List<Long> partitionIds = List.of(11L, 22L, 33L);
        List<Object> applied = new ArrayList<>();

        Thread producer = new Thread(() -> editLog.logErasePartitions(partitionIds, applied::add));
        producer.start();

        // Every entry reaches the queue before the producer is released: nothing has been committed yet.
        while (logQueue.size() < partitionIds.size()) {
            Thread.sleep(10);
        }
        Assertions.assertEquals(partitionIds.size(), logQueue.size());
        Assertions.assertTrue(producer.isAlive());
        Assertions.assertTrue(applied.isEmpty());

        // Each queued entry is an ordinary OP_ERASE_PARTITION_V2 record, in submission order.
        List<JournalTask> tasks = new ArrayList<>();
        logQueue.drainTo(tasks);
        for (int i = 0; i < tasks.size(); i++) {
            Assertions.assertEquals(partitionIds.get(i), readErasedPartitionId(tasks.get(i)));
        }

        // The producer only returns once all of them are committed, then applies them once, inside the fence.
        tasks.forEach(JournalTask::markSucceed);
        producer.join(10_000);
        Assertions.assertFalse(producer.isAlive());
        Assertions.assertEquals(List.of(partitionIds), applied);
        Assertions.assertEquals(0, editLog.inFlightForTest());
        Assertions.assertEquals(0, logQueue.size());
    }

    @Test
    public void testLogErasePartitionsAppliesOnlyCommittedEntries() throws Exception {
        BlockingQueue<JournalTask> logQueue = new ArrayBlockingQueue<>(100);
        EditLog editLog = new EditLog(logQueue);
        List<Long> partitionIds = List.of(11L, 22L, 33L);
        List<Object> applied = new ArrayList<>();
        AtomicReference<Throwable> thrown = new AtomicReference<>();

        Thread producer = new Thread(() -> {
            try {
                editLog.logErasePartitions(partitionIds, applied::add);
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        producer.start();
        while (logQueue.size() < partitionIds.size()) {
            Thread.sleep(10);
        }
        List<JournalTask> tasks = new ArrayList<>();
        logQueue.drainTo(tasks);

        // The second entry is aborted; the other two commit.
        tasks.get(0).markSucceed();
        tasks.get(1).markAbort(new JournalWriteException(JournalWriteException.Reason.WRITER_ABORTED, "writer sealed"));
        tasks.get(2).markSucceed();
        producer.join(10_000);
        Assertions.assertFalse(producer.isAlive());

        // Memory is applied for exactly what is durable, and the failure still reaches the caller.
        Assertions.assertEquals(List.of(List.of(11L, 33L)), applied);
        Assertions.assertInstanceOf(EditLogException.class, thrown.get());
        Assertions.assertEquals(0, editLog.inFlightForTest());
    }

    @Test
    public void testLogErasePartitionsWithNothingToLogDoesNotTouchTheQueue() {
        BlockingQueue<JournalTask> logQueue = new ArrayBlockingQueue<>(1);
        EditLog editLog = new EditLog(logQueue);
        List<Object> applied = new ArrayList<>();
        editLog.logErasePartitions(List.of(), applied::add);
        editLog.logErasePartitions(null, applied::add);
        Assertions.assertEquals(0, logQueue.size());
        Assertions.assertTrue(applied.isEmpty());
        Assertions.assertEquals(0, editLog.inFlightForTest());
    }

    @Test
    public void testLogErasePartitionsRejectedWhenGateClosed() {
        BlockingQueue<JournalTask> logQueue = new ArrayBlockingQueue<>(10);
        EditLog editLog = new EditLog(logQueue, false);
        List<Object> applied = new ArrayList<>();
        Assertions.assertThrows(EditLogException.class,
                () -> editLog.logErasePartitions(List.of(11L, 22L), applied::add));
        Assertions.assertEquals(0, logQueue.size());
        Assertions.assertTrue(applied.isEmpty());
    }

    @Test
    public void testInterrupt() throws Exception {
        // block if more than one task is put
        BlockingQueue<JournalTask> journalQueue = new ArrayBlockingQueue<>(1);
        Thread t1 = new Thread(new Runnable() {
            @Override
            public void run() {
                EditLog editLog = new EditLog(journalQueue);
                editLog.logEdit((short) 1, new Text("111"));
            }
        });

        t1.start();
        while (journalQueue.isEmpty()) {
            Thread.sleep(50);
        }
        // t1 is blocked in task.get() now
        Assertions.assertEquals(1, journalQueue.size());

        // t2 will be blocked in queue.put() because queue is full
        Thread t2 = new Thread(new Runnable() {
            @Override
            public void run() {
                EditLog editLog = new EditLog(journalQueue);
                editLog.logEdit((short) 2, new Text("222"));
            }
        });
        t2.start();

        // t1 got interrupt exception while blocking in task.get()
        for (int i = 0; i != 3; i++) {
            t1.interrupt();
            Thread.sleep(100);
        }

        // t2 got interrupt exception while blocking in queue.put()
        for (int i = 0; i != 3; i++) {
            t2.interrupt();
            Thread.sleep(100);
        }

        Assertions.assertEquals(1, journalQueue.size());
        JournalTask task = journalQueue.take();

        task.markSucceed();
        task = journalQueue.take();
        task.markSucceed();

        t1.join();
        t2.join();
    }

    private GlobalStateMgr mockGlobalStateMgr() throws Exception {
        GlobalStateMgr globalStateMgr = GlobalStateMgr.getCurrentState();

        NodeMgr nodeMgr = new NodeMgr();
        Field field1 = nodeMgr.getClass().getDeclaredField("frontends");
        field1.setAccessible(true);

        ConcurrentHashMap<String, Frontend> frontends = new ConcurrentHashMap<>();
        Frontend fe1 = new Frontend(FrontendNodeType.LEADER, "testName", "127.0.0.1", 1000);
        frontends.put("testName", fe1);
        field1.set(nodeMgr, frontends);

        Field field2 = globalStateMgr.getClass().getDeclaredField("nodeMgr");
        field2.setAccessible(true);
        field2.set(globalStateMgr, nodeMgr);

        return globalStateMgr;
    }

    @Test
    public void testOpAddKeyJournalEntity() throws Exception {
        EncryptionKeyPB pb = new EncryptionKeyPB();
        pb.setId(KeyMgr.DEFAULT_MASTER_KYE_ID);
        pb.algorithm = EncryptionAlgorithmPB.AES_128;
        pb.plainKey = new byte[16];
        pb.type = EncryptionKeyTypePB.NORMAL_KEY;
        pb.createTime = 3L;
        DataOutputBuffer buffer = new DataOutputBuffer(1024);
        JournalEntity entity = new JournalEntity(OperationType.OP_ADD_KEY, new Text(GsonUtils.GSON.toJson(pb)));
        buffer.writeShort(entity.opCode());
        entity.data().write(buffer);

        DataInputStream in = new DataInputStream(new ByteArrayInputStream(buffer.getData()));
        short opCode = in.readShort();
        JournalEntity replayEntry = new JournalEntity(opCode, EditLogDeserializer.deserialize(opCode, in));
        Assertions.assertEquals(OperationType.OP_ADD_KEY, replayEntry.opCode());
    }

    @Test
    public void testOpAddKey() throws Exception {
        GlobalStateMgr mgr = mockGlobalStateMgr();
        EncryptionKeyPB pb = new EncryptionKeyPB();
        pb.setId(KeyMgr.DEFAULT_MASTER_KYE_ID);
        pb.algorithm = EncryptionAlgorithmPB.AES_128;
        pb.plainKey = new byte[16];
        pb.type = EncryptionKeyTypePB.NORMAL_KEY;
        pb.createTime = 3L;
        JournalEntity journal = new JournalEntity(OperationType.OP_ADD_KEY, new Text(GsonUtils.GSON.toJson(pb)));
        EditLog editLog = new EditLog(null);
        editLog.loadJournal(mgr, journal);
        Assertions.assertEquals(1, mgr.getKeyMgr().numKeys());
    }

    @Test
    public void testLoadJournalException(@Mocked GlobalStateMgr globalStateMgr) {
        // set data to null, and it will throw NPE in loadJournal()
        JournalEntity journal = new JournalEntity(OperationType.OP_SAVE_NEXTID, null);

        EditLog editLog = new EditLog(null);
        new Expectations() {
            {
                globalStateMgr.getEditLog();
                result = editLog;
            }
        };

        try {
            GlobalStateMgr.getCurrentState().getEditLog().loadJournal(GlobalStateMgr.getCurrentState(), journal);
        } catch (JournalInconsistentException e) {
            Assertions.assertEquals(OperationType.OP_SAVE_NEXTID, e.getOpCode());
        }
    }
}
