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

package com.starrocks.catalog;

import com.starrocks.sql.ast.KeysType;
import com.starrocks.type.VarcharType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * OlapTable.getGlobalDictVersionTime() counts only formal physical partitions that were ever loaded.
 */
public class OlapTableGlobalDictVersionTimeTest {
    private static final long LOADED_VERSION = PhysicalPartition.PARTITION_INIT_VERSION + 1;

    private long nextId = 40000L;

    private OlapTable newTable() {
        return new OlapTable(nextId++, "dict_version_t", List.of(new Column("c1", VarcharType.VARCHAR)),
                KeysType.DUP_KEYS, new SinglePartitionInfo(), new RandomDistributionInfo(1));
    }

    private Partition newPartition(String name, long visibleVersion, long visibleVersionTime) {
        long partitionId = nextId++;
        Partition partition = new Partition(partitionId, nextId++, name,
                new MaterializedIndex(nextId++, MaterializedIndex.IndexState.NORMAL), new RandomDistributionInfo(1));
        partition.getDefaultPhysicalPartition().setVisibleVersion(visibleVersion, visibleVersionTime);
        return partition;
    }

    @Test
    public void testNoLoadedPartition() {
        OlapTable table = newTable();
        Assertions.assertEquals(0L, table.getGlobalDictVersionTime());
        table.addPartition(newPartition("p1", PhysicalPartition.PARTITION_INIT_VERSION, 5000L));
        Assertions.assertEquals(0L, table.getGlobalDictVersionTime());
    }

    @Test
    public void testNewestLoadedPartitionWins() {
        OlapTable table = newTable();
        table.addPartition(newPartition("p1", LOADED_VERSION, 1000L));
        table.addPartition(newPartition("p2", LOADED_VERSION + 3, 3000L));
        table.addPartition(newPartition("p3", PhysicalPartition.PARTITION_INIT_VERSION, 9000L));
        Assertions.assertEquals(3000L, table.getGlobalDictVersionTime());
    }

    /**
     * A partition with several physical partitions (random bucketing adds them as it grows): each one counts only
     * once it was loaded, whatever its partition's other physical partitions hold.
     */
    @Test
    public void testPhysicalPartitionsCountOneByOne() {
        OlapTable table = newTable();
        Partition partition = newPartition("p1", LOADED_VERSION, 1000L);
        PhysicalPartition emptySub = new PhysicalPartition(nextId++, partition.getId(),
                new MaterializedIndex(nextId++, MaterializedIndex.IndexState.NORMAL));
        emptySub.setVisibleVersion(PhysicalPartition.PARTITION_INIT_VERSION, 9000L);
        partition.addSubPartition(emptySub);
        table.addPartition(partition);
        Assertions.assertEquals(1000L, table.getGlobalDictVersionTime());

        emptySub.setVisibleVersion(LOADED_VERSION, 9500L);
        Assertions.assertEquals(9500L, table.getGlobalDictVersionTime());
    }

    /**
     * Temp partitions are not counted, as before: a scan of one gets no global dict (DecodeCollector), and replacing
     * a formal partition with one drops the table's dicts (replaceTempPartitions).
     */
    @Test
    public void testTempPartitionIsNotCounted() {
        OlapTable table = newTable();
        table.addPartition(newPartition("p1", LOADED_VERSION, 1000L));
        table.addTempPartition(newPartition("tp1", LOADED_VERSION, 7000L));
        Assertions.assertEquals(1000L, table.getGlobalDictVersionTime());
    }

    /**
     * TRUNCATE swaps every partition for a new empty one: the version falls back, so an existing dict stays valid. It
     * holds every value the table can now contain (none), and the next load, from version 1 to 2, advances it again.
     */
    @Test
    public void testTruncatedPartitionIsNotCounted() {
        OlapTable table = newTable();
        Partition loaded = newPartition("p1", LOADED_VERSION, 1000L);
        table.addPartition(loaded);
        Assertions.assertEquals(1000L, table.getGlobalDictVersionTime());

        Partition truncated = newPartition("p1", PhysicalPartition.PARTITION_INIT_VERSION, 5000L);
        table.replacePartition(-1L, truncated);
        Assertions.assertEquals(0L, table.getGlobalDictVersionTime());

        truncated.getDefaultPhysicalPartition().setVisibleVersion(LOADED_VERSION, 6000L);
        Assertions.assertEquals(6000L, table.getGlobalDictVersionTime());
    }
}
