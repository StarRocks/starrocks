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

package com.starrocks.statistic;

import com.starrocks.common.io.DataOutputBuffer;
import com.starrocks.journal.JournalEntity;
import com.starrocks.journal.JournalTask;
import com.starrocks.persist.EditLog;
import com.starrocks.persist.EditLogDeserializer;
import com.starrocks.persist.OperationType;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.server.GlobalStateMgr;
import mockit.Delegate;
import mockit.Expectations;
import mockit.Mocked;
import mockit.Verifications;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;

class FirstLoadRowCountEventTest {
    private static BasicStatsMeta meta() {
        return new BasicStatsMeta(10, 20, List.of("c"), StatsConstants.AnalyzeType.FULL, LocalDateTime.now(), Map.of());
    }

    // Use the real writer, opcode and deserializer. Only the durable queue acknowledgement is simulated.
    private static BasicStatsMeta roundTrip(BasicStatsMeta live, List<Long> ids) throws Exception {
        AtomicReference<JournalTask> written = new AtomicReference<>();
        AtomicReference<Object> applied = new AtomicReference<>();
        EditLog log = new EditLog(new ArrayBlockingQueue<JournalTask>(1) {
            @Override
            public void put(JournalTask task) {
                Assertions.assertNull(applied.get());
                written.set(task);
                task.markSucceed();
            }
        });
        log.logAddBasicStatsMeta(live, ids, applied::set);
        Assertions.assertSame(live, applied.get());
        DataOutputBuffer bytes = written.get().getBuffer();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.getData(), 0, bytes.getLength()))) {
            short op = in.readShort();
            Assertions.assertEquals(OperationType.OP_ADD_BASIC_STATS_META, op);
            return (BasicStatsMeta) EditLogDeserializer.deserialize(op, in);
        }
    }

    @Test
    void scopeIsBoundedAndNeverBecomesPersistentCoverage() throws Exception {
        BasicStatsMeta live = meta();
        BasicStatsMeta event = roundTrip(live, List.of(101L, 102L));
        Assertions.assertNull(live.takeRowCountRefreshPartitions());
        Assertions.assertEquals(List.of(101L, 102L), event.takeRowCountRefreshPartitions());
        Assertions.assertFalse(GsonUtils.GSON.toJson(event).contains("rowCountRefreshPartitionIds"));
        Assertions.assertNull(roundTrip(event, null).takeRowCountRefreshPartitions());
        Assertions.assertEquals(List.of(), roundTrip(live, List.of()).takeRowCountRefreshPartitions());
        Assertions.assertNull(roundTrip(live, List.of(-1L)).takeRowCountRefreshPartitions());
        List<Long> large = LongStream.rangeClosed(1, 65).boxed().toList();
        Assertions.assertEquals(64, roundTrip(live, large.subList(0, 64)).takeRowCountRefreshPartitions().size());
        Assertions.assertNull(roundTrip(live, large).takeRowCountRefreshPartitions());

        BasicStatsMeta unconsumed = roundTrip(live, List.of(101L));
        Assertions.assertFalse(unconsumed.toRowCountRefreshJournal(List.of(-1L)).has("rowCountRefreshPartitionIds"));
    }

    @Test
    void followerConsumesEventBeforePublishingMetadata(@Mocked GlobalStateMgr state, @Mocked AnalyzeMgr analyze)
            throws Exception {
        BasicStatsMeta event = roundTrip(meta(), List.of(101L));
        AtomicBoolean scopeStrippedBeforeReplay = new AtomicBoolean(false);
        new Expectations() {
            {
                state.getAnalyzeMgr();
                result = analyze;
                GlobalStateMgr.isCheckpointThread();
                result = false;
                analyze.replayAddBasicStatsMeta(event);
                result = new Delegate<Void>() {
                    @SuppressWarnings("unused")
                    public void replayAddBasicStatsMeta(BasicStatsMeta replayed) {
                        scopeStrippedBeforeReplay.set(
                                !GsonUtils.GSON.toJson(replayed).contains("rowCountRefreshPartitionIds"));
                    }
                };
            }
        };
        new EditLog(new ArrayBlockingQueue<>(1)).loadJournal(state,
                new JournalEntity(OperationType.OP_ADD_BASIC_STATS_META, event));
        new Verifications() {
            {
                analyze.replayAddBasicStatsMeta(event);
                times = 1;
                analyze.refreshBasicStatisticsCache(10L, 20L, List.of("c"), true, List.of(101L));
                times = 1;
            }
        };
        Assertions.assertTrue(scopeStrippedBeforeReplay.get());
        Assertions.assertNull(event.takeRowCountRefreshPartitions());
    }

    @Test
    void followerUsesTableWideRefreshForLegacyRecords(@Mocked GlobalStateMgr state, @Mocked AnalyzeMgr analyze)
            throws Exception {
        BasicStatsMeta event = roundTrip(meta(), null);
        new Expectations() {
            {
                state.getAnalyzeMgr();
                result = analyze;
                GlobalStateMgr.isCheckpointThread();
                result = false;
            }
        };
        new EditLog(new ArrayBlockingQueue<>(1)).loadJournal(state,
                new JournalEntity(OperationType.OP_ADD_BASIC_STATS_META, event));
        new Verifications() {
            {
                analyze.replayAddBasicStatsMeta(event);
                times = 1;
                analyze.refreshBasicStatisticsCache(10L, 20L, List.of("c"), true, null);
                times = 1;
            }
        };
    }

    @Test
    void checkpointReplaysMetadataWithoutRefreshingCache(@Mocked GlobalStateMgr state, @Mocked AnalyzeMgr analyze)
            throws Exception {
        BasicStatsMeta event = roundTrip(meta(), List.of(101L));
        new Expectations() {
            {
                state.getAnalyzeMgr();
                result = analyze;
                GlobalStateMgr.isCheckpointThread();
                result = true;
            }
        };
        new EditLog(new ArrayBlockingQueue<>(1)).loadJournal(state,
                new JournalEntity(OperationType.OP_ADD_BASIC_STATS_META, event));
        new Verifications() {
            {
                analyze.replayAddBasicStatsMeta(event);
                times = 1;
                analyze.refreshBasicStatisticsCache(10L, 20L, List.of("c"), true, List.of(101L));
                times = 0;
                analyze.refreshBasicStatisticsCache(10L, 20L, List.of("c"), true, null);
                times = 0;
            }
        };
        Assertions.assertNull(event.takeRowCountRefreshPartitions());
    }
}
