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

package com.starrocks.load.routineload;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.OlapTable;
import com.starrocks.common.DdlException;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.LoadException;
import com.starrocks.common.Pair;
import com.starrocks.common.jmockit.Deencapsulation;
import com.starrocks.common.util.KafkaUtil;
import com.starrocks.epack.load.routineload.RoutineLoadMgrEPack;
import com.starrocks.journal.JournalEntity;
import com.starrocks.persist.AlterRoutineLoadJobOperationLog;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.EditLogException;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.persist.RoutineLoadOperation;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.ast.CreateRoutineLoadStmt;
import com.starrocks.sql.ast.RoutineLoadDataSourceProperties;
import com.starrocks.utframe.UtFrameUtils;
import com.starrocks.warehouse.cngroup.ComputeResource;
import mockit.Invocation;
import mockit.Mock;
import mockit.MockUp;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Where a Kafka job starts to read a partition is decided once. A new leader, and an FE restarted from its image, go on
 * from the offsets the first leader resolved, also for the partitions that got no message since. Only the answers of the
 * Kafka brokers are faked: the jobs go through real scheduler rounds, and the follower replays what the leader journals.
 */
public class KafkaRoutineLoadStartOffsetTest {
    private static final String DB_NAME = "start_offset_db";
    private static final long DB_ID = 71001L;
    private static final long TABLE_ID = 71002L;
    private static final long JOB_ID = 71003L;

    // how CREATE ROUTINE LOAD says to start at the end of the partitions
    enum Start {
        // no offset, which means the end
        NOT_GIVEN,
        // property.kafka_default_offsets = OFFSET_END
        DEFAULT_OFFSETS,
        // kafka_partitions with kafka_offsets = OFFSET_END
        PARTITION_OFFSETS
    }

    private interface Step {
        void run() throws Exception;
    }

    private static final Step NOTHING = () -> { };

    // the first and the next offset of every partition of the topic
    private final Map<Integer, Long> beginningOffsets = Maps.newHashMap();
    private final Map<Integer, Long> endOffsets = Maps.newHashMap();
    // what happens while the brokers are asked for offsets
    private Step duringOffsetRequest = NOTHING;
    // what happens while they are asked for the partitions of the topic, as an ALTER does to check the ones it names
    private Step duringPartitionRequest = NOTHING;
    // what happens after an ALTER found that it can be done, before it is journaled
    private Step beforeAlterRecord = NOTHING;
    // what happens after prepare(), before the job is divided into tasks
    private Step beforeDivision = NOTHING;

    private RoutineLoadMgrEPack leader;
    private RoutineLoadMgr follower;

    @BeforeEach
    public void setUp() {
        UtFrameUtils.setUpForPersistTest();
        Database db = new Database(DB_ID, DB_NAME);
        db.registerTableUnlocked(new OlapTable(TABLE_ID, "t", null, null, null, null));
        GlobalStateMgr.getCurrentState().getLocalMetastore().replayCreateDb(db);
        leader = new RoutineLoadMgrEPack();
        follower = new RoutineLoadMgr();
        for (int partition = 0; partition < 3; partition++) {
            beginningOffsets.put(partition, 0L);
            endOffsets.put(partition, 100L);
        }

        new MockUp<KafkaUtil>() {
            @Mock
            public List<Integer> getAllKafkaPartitions(String brokerList, String topic,
                                                       ImmutableMap<String, String> properties,
                                                       ComputeResource computeResource) throws Exception {
                duringPartitionRequest.run();
                return new ArrayList<>(endOffsets.keySet());
            }

            @Mock
            public Map<Integer, Long> getLatestOffsets(String brokerList, String topic,
                                                       ImmutableMap<String, String> properties,
                                                       List<Integer> partitions,
                                                       ComputeResource computeResource) throws Exception {
                return answerOffsetRequest(partitions, endOffsets);
            }

            @Mock
            public Map<Integer, Long> getBeginningOffsets(String brokerList, String topic,
                                                          ImmutableMap<String, String> properties,
                                                          List<Integer> partitions,
                                                          ComputeResource computeResource) throws Exception {
                return answerOffsetRequest(partitions, beginningOffsets);
            }
        };
    }

    @AfterEach
    public void tearDown() {
        UtFrameUtils.tearDownForPersisTest();
    }

    private Map<Integer, Long> answerOffsetRequest(List<Integer> partitions, Map<Integer, Long> offsets)
            throws Exception {
        Map<Integer, Long> answer = Maps.newHashMap();
        for (int partition : partitions) {
            if (!offsets.containsKey(partition)) {
                // the BE fails the whole request
                throw new LoadException("unknown partition " + partition);
            }
            answer.put(partition, offsets.get(partition));
        }
        duringOffsetRequest.run();
        return answer;
    }

    // every partition gets this many messages
    private void produce(long messages) {
        endOffsets.replaceAll((partition, offset) -> offset + messages);
    }

    // CREATE ROUTINE LOAD
    private void createJob(String executionMode, Start start) throws Exception {
        KafkaRoutineLoadJob job = newJob(executionMode);
        if (start == Start.DEFAULT_OFFSETS) {
            setDefaultOffsets(job, KafkaProgress.OFFSET_END);
        } else if (start == Start.PARTITION_OFFSETS) {
            List<Integer> partitions = Lists.newArrayList(endOffsets.keySet());
            Deencapsulation.setField(job, "customKafkaPartitions", partitions);
            for (int partition : partitions) {
                ((KafkaProgress) job.getProgress()).addPartitionOffset(
                        Pair.create(partition, KafkaProgress.OFFSET_END_VAL));
            }
        }
        addJob(job);
    }

    private static KafkaRoutineLoadJob newJob(String executionMode) {
        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(JOB_ID, "job", DB_ID, TABLE_ID, "broker:9092", "topic");
        job.setOrigStmt(new OriginStatementInfo("CREATE ROUTINE LOAD " + DB_NAME + ".job ON t FROM KAFKA", 0));
        Map<String, String> jobProperties = Deencapsulation.getField(job, "jobProperties");
        jobProperties.put("execution_mode", executionMode);
        return job;
    }

    private static void setDefaultOffsets(KafkaRoutineLoadJob job, String offsets) {
        Map<String, String> customProperties = Deencapsulation.getField(job, "customProperties");
        customProperties.put(CreateRoutineLoadStmt.KAFKA_DEFAULT_OFFSETS, offsets);
    }

    private void addJob(KafkaRoutineLoadJob job) throws Exception {
        leader.addRoutineLoadJob(job, DB_NAME);
        new MockUp<KafkaRoutineLoadJob>() {
            // a classic job is divided into this many tasks, whatever compute nodes there are
            @Mock
            public int calculateCurrentConcurrentTaskNum() throws Exception {
                beforeDivision.run();
                return 3;
            }

            @Mock
            public RoutineLoadDataSourceProperties completeDataSourceProperties(
                    Invocation invocation, RoutineLoadDataSourceProperties properties) throws Exception {
                beforeAlterRecord.run();
                return invocation.proceed();
            }
        };
    }

    // One round of the scheduler: the partition refresh, and prepare() and the division into tasks of a job that waits
    // to be scheduled
    private static void schedule(RoutineLoadMgr mgr) {
        Deencapsulation.invoke(new RoutineLoadScheduler(mgr), "process");
    }

    // The offsets the tasks of the job start to read at
    private static Map<Integer, Long> taskOffsets(RoutineLoadMgr mgr) {
        Map<Integer, Long> offsets = Maps.newHashMap();
        List<RoutineLoadTaskInfo> tasks = Deencapsulation.getField(mgr.getJob(JOB_ID), "routineLoadTaskInfoList");
        for (RoutineLoadTaskInfo task : tasks) {
            offsets.putAll(((KafkaTaskInfo) task).getPartitionIdToOffset());
        }
        return offsets;
    }

    private static Map<Integer, Long> progress(RoutineLoadMgr mgr) {
        return ((KafkaProgress) mgr.getJob(JOB_ID).getProgress()).getPartitionIdToOffset();
    }

    // The follower replays what was journaled since the last call. Returns how many of the records carry offsets.
    private long catchUp() throws Exception {
        List<JournalEntity> journal = UtFrameUtils.PseudoJournalReplayer.drainFollowerJournal();
        for (JournalEntity entity : journal) {
            switch (entity.opCode()) {
                case OperationType.OP_CREATE_ROUTINE_LOAD_JOB_V2:
                    follower.replayCreateRoutineLoadJob((RoutineLoadJob) entity.data());
                    break;
                case OperationType.OP_CHANGE_ROUTINE_LOAD_JOB_V2:
                    follower.replayChangeRoutineLoadJob((RoutineLoadOperation) entity.data());
                    break;
                case OperationType.OP_ALTER_ROUTINE_LOAD_JOB:
                    follower.replayAlterRoutineLoadJob((AlterRoutineLoadJobOperationLog) entity.data());
                    break;
                default:
                    Assertions.fail("unexpected record " + entity);
            }
        }
        return countOffsetRecords(journal);
    }

    private static long countOffsetRecords(List<JournalEntity> journal) {
        return journal.stream().filter(entity -> entity.opCode() == OperationType.OP_ALTER_ROUTINE_LOAD_JOB).count();
    }

    // The leader commits the messages of partition 0 up to `lastOffset`, and the follower replays the commit. What is
    // journaled of a commit has the partitions it consumed messages of only, in both execution modes.
    private void commitPartition0(long lastOffset) throws Exception {
        catchUp();
        for (RoutineLoadMgr mgr : List.of(leader, follower)) {
            mgr.getJob(JOB_ID).getProgress().update(new KafkaProgress(Maps.newHashMap(Map.of(0, lastOffset))));
        }
    }

    // PAUSE, ALTER and RESUME ROUTINE LOAD
    private void alter(String... dataSourceProperties) throws Exception {
        RoutineLoadJob job = leader.getJob(JOB_ID);
        if (job.getState() != RoutineLoadJob.JobState.PAUSED) {
            job.updateState(RoutineLoadJob.JobState.PAUSED,
                    new ErrorReason(InternalErrorCode.MANUAL_PAUSE_ERR, "paused to be altered"));
        }
        Map<String, String> properties = Maps.newHashMap();
        for (int i = 0; i < dataSourceProperties.length; i += 2) {
            properties.put(dataSourceProperties[i], dataSourceProperties[i + 1]);
        }
        RoutineLoadDataSourceProperties altered = new RoutineLoadDataSourceProperties("KAFKA", properties);
        altered.analyze();
        String statement = altered.toString();
        job.modifyJob(null, null, altered, null);
        // the journal record can have more partitions than the statement gives, which stays as it is
        Assertions.assertEquals(statement, altered.toString());
        job.updateState(RoutineLoadJob.JobState.NEED_SCHEDULE, null);
    }

    @ParameterizedTest
    @CsvSource({"classic, NOT_GIVEN", "classic, DEFAULT_OFFSETS", "classic, PARTITION_OFFSETS",
            "coordinated, NOT_GIVEN", "coordinated, DEFAULT_OFFSETS", "coordinated, PARTITION_OFFSETS"})
    public void testNewLeaderKeepsStartOfIdlePartitions(String executionMode, Start start) throws Exception {
        createJob(executionMode, start);
        schedule(leader);
        Assertions.assertEquals(Map.of(0, 100L, 1, 100L, 2, 100L), taskOffsets(leader));
        Assertions.assertEquals(1, catchUp());
        commitPartition0(149);

        // every partition gets messages while there is no leader
        produce(20);
        schedule(follower);

        Assertions.assertEquals(Map.of(0, 150L, 1, 100L, 2, 100L), taskOffsets(follower));
        // the start of every partition is known by now
        Assertions.assertEquals(0,
                countOffsetRecords(UtFrameUtils.PseudoJournalReplayer.drainFollowerJournal()));
    }

    @Test
    public void testLeaderChangeBeforeTheFirstCommit() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        schedule(leader);
        catchUp();

        produce(20);
        schedule(follower);

        Assertions.assertEquals(Map.of(0, 100L, 1, 100L, 2, 100L), taskOffsets(follower));
    }

    @Test
    public void testPartitionAddedLater() throws Exception {
        createJob("classic", Start.DEFAULT_OFFSETS);
        schedule(leader);
        commitPartition0(149);
        beginningOffsets.put(3, 0L);
        endOffsets.put(3, 40L);
        schedule(leader);
        Assertions.assertEquals(Map.of(0, 150L, 1, 100L, 2, 100L, 3, 40L), taskOffsets(leader));
        Assertions.assertEquals(1, catchUp());

        produce(20);
        schedule(follower);

        Assertions.assertEquals(Map.of(0, 150L, 1, 100L, 2, 100L, 3, 40L), taskOffsets(follower));
    }

    @Test
    public void testRestartFromImage() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        schedule(leader);
        commitPartition0(149);
        UtFrameUtils.PseudoImage image = new UtFrameUtils.PseudoImage();
        follower.saveRoutineLoadJobsV2(image.getImageWriter());

        RoutineLoadMgr restarted = new RoutineLoadMgr();
        restarted.loadRoutineLoadJobsV2(image.getMetaBlockReader());
        produce(20);
        schedule(restarted);

        Assertions.assertEquals(Map.of(0, 150L, 1, 100L, 2, 100L), taskOffsets(restarted));
    }

    // With a number for kafka_default_offsets no broker has to be asked. The start is journaled all the same, since an
    // ALTER can change the default for the partitions a new leader does not know.
    @Test
    public void testDefaultOffsetsAlteredLater() throws Exception {
        KafkaRoutineLoadJob job = newJob("classic");
        setDefaultOffsets(job, "50");
        addJob(job);
        schedule(leader);
        alter("property." + CreateRoutineLoadStmt.KAFKA_DEFAULT_OFFSETS, KafkaProgress.OFFSET_END);
        catchUp();

        schedule(follower);

        Assertions.assertEquals(Map.of(0, 50L, 1, 50L, 2, 50L), taskOffsets(follower));
    }

    // The job cannot be scheduled, as no broker answers where partition 0 ends. The start of the other partitions is known
    // by then, and the ALTER is the first record that can have it.
    @Test
    public void testDefaultOffsetsAlteredBeforeTheJobIsScheduled() throws Exception {
        KafkaRoutineLoadJob job = newJob("classic");
        setDefaultOffsets(job, "50");
        ((KafkaProgress) job.getProgress()).addPartitionOffset(Pair.create(0, KafkaProgress.OFFSET_END_VAL));
        addJob(job);
        duringOffsetRequest = () -> {
            throw new LoadException("no broker answers");
        };
        schedule(leader);
        duringOffsetRequest = NOTHING;
        alter("property." + CreateRoutineLoadStmt.KAFKA_DEFAULT_OFFSETS, KafkaProgress.OFFSET_END);
        catchUp();

        schedule(follower);

        Assertions.assertEquals(Map.of(0, 100L, 1, 50L, 2, 50L), taskOffsets(follower));
    }

    // An ALTER that only changes properties of the job. It is the first record that can have the partitions of the job, and
    // it has them, while the statement still gives no data source properties.
    @Test
    public void testAlterOfJobPropertiesBeforeTheJobIsScheduled() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        duringOffsetRequest = () -> {
            throw new LoadException("no broker answers");
        };
        schedule(leader);
        alter();
        catchUp();

        Assertions.assertEquals(Map.of(0, KafkaProgress.OFFSET_END_VAL, 1, KafkaProgress.OFFSET_END_VAL,
                2, KafkaProgress.OFFSET_END_VAL), progress(follower));
    }

    // The job knows its partitions but not their start when an ALTER gives the offset of one of them. If a new leader got
    // that partition alone, it would take the others for new ones and read them from their beginning.
    @Test
    public void testAlterOfOnePartitionJournalsAllPartitions() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        duringOffsetRequest = () -> {
            throw new LoadException("no broker answers");
        };
        schedule(leader);
        Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, leader.getJob(JOB_ID).getState());
        duringOffsetRequest = NOTHING;
        alter(CreateRoutineLoadStmt.KAFKA_PARTITIONS_PROPERTY, "0", CreateRoutineLoadStmt.KAFKA_OFFSETS_PROPERTY, "50");
        catchUp();

        schedule(follower);

        Assertions.assertEquals(Map.of(0, 50L, 1, 100L, 2, 100L), taskOffsets(follower));
    }

    // The answer of the brokers stands for the partitions the ALTER does not name. One that it sets to the end again starts
    // at the end after the ALTER.
    @Test
    public void testAlterOffsetsWhileTheBrokersAreAsked() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        duringOffsetRequest = () -> {
            duringOffsetRequest = NOTHING;
            produce(20);
            alter(CreateRoutineLoadStmt.KAFKA_PARTITIONS_PROPERTY, "1,2",
                    CreateRoutineLoadStmt.KAFKA_OFFSETS_PROPERTY, "30,OFFSET_END");
        };
        schedule(leader);
        Assertions.assertEquals(Map.of(), taskOffsets(leader));

        schedule(leader);

        Assertions.assertEquals(Map.of(0, 100L, 1, 30L, 2, 120L), taskOffsets(leader));
        catchUp();
        Assertions.assertEquals(Map.of(0, 100L, 1, 30L, 2, 120L), progress(follower));
    }

    // An ALTER of the brokers does not move the offsets, whether it comes before or after the answer. If the brokers were
    // asked again, the job would skip what arrived since.
    @Test
    public void testAlterBrokersWhileTheyAreAsked() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        duringOffsetRequest = () -> {
            duringOffsetRequest = NOTHING;
            produce(20);
            alter(CreateRoutineLoadStmt.KAFKA_BROKER_LIST_PROPERTY, "other_broker:9092");
        };
        schedule(leader);

        Assertions.assertEquals(Map.of(0, 100L, 1, 100L, 2, 100L), taskOffsets(leader));
        catchUp();
        Assertions.assertEquals(Map.of(0, 100L, 1, 100L, 2, 100L), progress(follower));
    }

    // The topic has fewer partitions on the brokers that the job is altered to. Nobody can tell any more where the one that
    // is gone starts, which must not keep the job from reading the others. That holds whichever FE leads, and also if the
    // job is resumed just after the scheduler looked up the partitions: this leader has the old ones then, a new one none.
    @Test
    public void testAlterToBrokersWithFewerPartitions() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        duringOffsetRequest = () -> {
            throw new LoadException("no broker answers");
        };
        schedule(leader);
        duringOffsetRequest = NOTHING;
        alter(CreateRoutineLoadStmt.KAFKA_BROKER_LIST_PROPERTY, "other_broker:9092");
        endOffsets.remove(2);
        catchUp();

        for (RoutineLoadMgr mgr : List.of(leader, follower)) {
            mgr.getJob(JOB_ID).prepare();
            Assertions.assertEquals(Map.of(0, 100L, 1, 100L, 2, KafkaProgress.OFFSET_END_VAL), progress(mgr));
            schedule(mgr);
            Assertions.assertEquals(Map.of(0, 100L, 1, 100L), taskOffsets(mgr));
        }
    }

    // The ALTER that lets a job read all partitions also gives the offset of one that the job did not read so far. If the
    // job is resumed just after the scheduler looked up the partitions, it reads that one from the next round on, but
    // starts at the end as of now.
    @Test
    public void testAlterOffsetOfAPartitionNotReadSoFar() throws Exception {
        KafkaRoutineLoadJob job = newJob("classic");
        Deencapsulation.setField(job, "customKafkaPartitions", Lists.newArrayList(0));
        ((KafkaProgress) job.getProgress()).addPartitionOffset(Pair.create(0, KafkaProgress.OFFSET_END_VAL));
        addJob(job);
        schedule(leader);
        alter("property." + CreateRoutineLoadStmt.KAFKA_PARTITION_DISCOVERY, "true",
                CreateRoutineLoadStmt.KAFKA_PARTITIONS_PROPERTY, "1",
                CreateRoutineLoadStmt.KAFKA_OFFSETS_PROPERTY, KafkaProgress.OFFSET_END);

        leader.getJob(JOB_ID).prepare();
        produce(20);
        schedule(leader);

        Assertions.assertEquals(Map.of(0, 100L, 1, 100L, 2, 0L), taskOffsets(leader));
        catchUp();
        Assertions.assertEquals(Map.of(0, 100L, 1, 100L, 2, 0L), progress(follower));
    }

    // Tasks never start at an offset that is not journaled, also when the job is altered after prepare()
    @Test
    public void testAlterOffsetBeforeTheDivisionIntoTasks() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        beforeDivision = () -> {
            beforeDivision = NOTHING;
            produce(20);
            alter(CreateRoutineLoadStmt.KAFKA_PARTITIONS_PROPERTY, "1",
                    CreateRoutineLoadStmt.KAFKA_OFFSETS_PROPERTY, KafkaProgress.OFFSET_END);
        };
        schedule(leader);
        Assertions.assertEquals(Map.of(), taskOffsets(leader));

        schedule(leader);

        Assertions.assertEquals(Map.of(0, 100L, 1, 120L, 2, 100L), taskOffsets(leader));
        catchUp();
        Assertions.assertEquals(Map.of(0, 100L, 1, 120L, 2, 100L), progress(follower));
    }

    // Every refresh of a failover group puts a new copy of the job under the same ID. The answer of the brokers belongs to
    // the copy before it, so it must not reach the new one through the journal.
    @Test
    public void testFailoverGroupReplacesTheJobWhileTheBrokersAreAsked() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        duringOffsetRequest = () -> leader.registerOrUpdateJob(newJob("classic"));
        schedule(leader);

        Assertions.assertEquals(0, catchUp());
        Assertions.assertEquals(Map.of(), progress(follower));
    }

    // The same for an ALTER, which journals the offsets of the partitions it does not name too. The new copy comes from the
    // journal if another FE led for a while and this one leads again.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFailoverGroupReplacesTheJobWhileItIsAltered(boolean replayed) throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        schedule(leader);
        catchUp();
        duringPartitionRequest = () -> {
            if (replayed) {
                leader.replayCreateRoutineLoadJob(newJob("classic"));
                follower.replayCreateRoutineLoadJob(newJob("classic"));
            } else {
                leader.registerOrUpdateJob(newJob("classic"));
            }
        };

        Assertions.assertThrows(DdlException.class, () -> alter(CreateRoutineLoadStmt.KAFKA_PARTITIONS_PROPERTY, "0",
                CreateRoutineLoadStmt.KAFKA_OFFSETS_PROPERTY, "50"));

        Assertions.assertEquals(0, catchUp());
        Assertions.assertEquals(Map.of(), progress(follower));
    }

    // Here the new copy comes between the check and the journal record of the ALTER, while another FE leads. The replay
    // waits, and until it is done this FE cannot lead again. So the journal refuses the record.
    @Test
    public void testReplayOfTheNewCopyWaitsForTheAlter() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        schedule(leader);
        EditLog editLog = GlobalStateMgr.getCurrentState().getEditLog();
        RoutineLoadJob oldCopy = leader.getJob(JOB_ID);
        RoutineLoadJob newCopy = newJob("classic");
        Thread nextTerm = new Thread(() -> {
            leader.replayCreateRoutineLoadJob(newCopy);
            editLog.openWalGate();
        });
        beforeAlterRecord = () -> {
            editLog.closeWalGate();
            nextTerm.start();
            Awaitility.await().until(() -> !nextTerm.isAlive() || oldCopy.lock.hasQueuedThread(nextTerm));
        };

        Assertions.assertThrows(EditLogException.class, () -> alter(CreateRoutineLoadStmt.KAFKA_PARTITIONS_PROPERTY, "0",
                CreateRoutineLoadStmt.KAFKA_OFFSETS_PROPERTY, "50"));

        nextTerm.join();
        Assertions.assertSame(newCopy, leader.getJob(JOB_ID));
    }

    // A stopped job is removed some time after it ended, and a record for a job that is not there fails the replay
    @Test
    public void testStopWhileTheBrokersAreAsked() throws Exception {
        createJob("classic", Start.NOT_GIVEN);
        duringOffsetRequest = () -> leader.getJob(JOB_ID).updateState(RoutineLoadJob.JobState.STOPPED,
                new ErrorReason(InternalErrorCode.MANUAL_STOP_ERR, "stopped by the user"));
        schedule(leader);

        Assertions.assertEquals(0, catchUp());
        Assertions.assertEquals(RoutineLoadJob.JobState.STOPPED, follower.getJob(JOB_ID).getState());
    }
}
