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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.common.Pair;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

public class KafkaProgressTest {

    // the offsets of those of the given partitions that the progress has
    @Test
    public void testOffsetsOfSomePartitions() {
        KafkaProgress progress = new KafkaProgress(Maps.newHashMap(Map.of(0, 10L, 1, 20L, 2, 30L)));
        Assertions.assertEquals(Map.of(0, 10L, 2, 30L), progress.getPartitionIdToOffset(List.of(2, 0, 5)));
        Assertions.assertEquals(Map.of(1, 20L), progress.getPartitionIdToOffset(Arrays.asList(1, null, 1)));
        Assertions.assertEquals(Map.of(), progress.getPartitionIdToOffset(List.of()));
    }

    @Test
    public void testModifyOffset() throws Exception {
        KafkaProgress progress = new KafkaProgress();
        progress.addPartitionOffset(Pair.create(0, KafkaProgress.OFFSET_END_VAL));
        progress.addPartitionOffset(Pair.create(1, KafkaProgress.OFFSET_BEGINNING_VAL));
        progress.addPartitionOffset(Pair.create(2, 10L));
        Assertions.assertEquals(List.of(0), progress.getPartitionsAt(KafkaProgress.OFFSET_END_VAL));
        Assertions.assertEquals(List.of(1), progress.getPartitionsAt(KafkaProgress.OFFSET_BEGINNING_VAL));

        // the offsets for a journal record are completed first, and applied after the record is written
        List<Pair<Integer, Long>> offsets = Lists.newArrayList(Pair.create(0, 100L), Pair.create(2, 20L));
        progress.addMissingPartitionsTo(offsets);
        Assertions.assertEquals(List.of(Pair.create(0, 100L), Pair.create(2, 20L),
                Pair.create(1, KafkaProgress.OFFSET_BEGINNING_VAL)), offsets);
        Assertions.assertEquals(Map.of(0, KafkaProgress.OFFSET_END_VAL, 1, KafkaProgress.OFFSET_BEGINNING_VAL, 2, 10L),
                progress.getPartitionIdToOffset());

        progress.modifyOffset(offsets);
        Assertions.assertEquals(Map.of(0, 100L, 1, KafkaProgress.OFFSET_BEGINNING_VAL, 2, 20L),
                progress.getPartitionIdToOffset());
    }
}
