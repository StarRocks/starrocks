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

package com.starrocks.connector.lance;

import com.starrocks.catalog.LanceTable;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.credential.CloudConfiguration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

public class LanceScalarIndexSelectorTest {
    private static LanceTable table(Supplier<List<LanceIndex>> loader) {
        return new LanceTable(1, "catalog", "db", "table", List.of(), "file:///rows.lance", 3,
                new CloudConfiguration(), List.of(0L, 3L, 7L, 11L), loader);
    }

    private static LanceIndex index(String name, String type, long rows, Long... ids) {
        return new LanceIndex(name, type, List.of("id"), "", List.of(new LanceIndex.Segment("s", List.of(ids))), rows);
    }

    @Test
    public void testSelectByEligibleTypeRowsAndName() {
        LanceTable table = table(() -> List.of(index("bitmap", "BITMAP", 99, 11L),
                index("vector", "IVF_FLAT", 999, 0L), index("tiny", "BTREE", 1, 0L),
                index("z", "BTREE", 20, 0L, 3L), index("a", "BTREE", 20, 7L, 50L)));
        var result = LanceScalarIndexSelector.select(table, Map.of("id", Set.of("BTREE")), "").orElseThrow();
        Assertions.assertEquals("a", result.index());
        Assertions.assertEquals(List.of(List.of(7L)), result.segments());
        Assertions.assertEquals(List.of(0L, 3L, 11L), result.uncovered());
        Assertions.assertEquals("bitmap", LanceScalarIndexSelector.select(table, Map.of(), "ID").orElseThrow().index());
    }

    @Test
    public void testInvalidCoverageCannotDropOrDuplicateFragments() {
        LanceIndex overlap = new LanceIndex("bad", "BTREE", List.of("id"), "",
                List.of(new LanceIndex.Segment("s", List.of(0L, 3L)), new LanceIndex.Segment("t", List.of(3L))), 90);
        var bad = List.of(overlap, index("stale", "BTREE", 8, 80L), index("empty", "BTREE", 10));
        Assertions.assertTrue(LanceScalarIndexSelector.select(table(() -> bad), Map.of(), "id").isEmpty());
        var usable = table(() -> List.of(overlap, index("valid", "BTREE", 2, 0L)));
        var selected = LanceScalarIndexSelector.select(usable, Map.of(), "id").orElseThrow();
        Assertions.assertEquals("valid", selected.index());
        Assertions.assertEquals(List.of(3L, 7L, 11L), selected.uncovered());
    }

    @Test
    public void testOptionalIndexDiscovery() {
        var unneeded = table(() -> Assertions.fail("Do not load indexes without a candidate"));
        Assertions.assertTrue(LanceScalarIndexSelector.select(unneeded, Map.of(), "").isEmpty());
        var legacy = table(() -> {
            throw new StarRocksConnectorException("Missing extension method");
        });
        Assertions.assertTrue(LanceScalarIndexSelector.select(legacy, Map.of(), "id").isEmpty());
    }
}
