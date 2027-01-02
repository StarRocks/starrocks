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
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class LanceAnnQueryTest {
    private static final String FIRST = "14f86e9c-6f61-4fd2-8f84-bfa052a97952";
    private static final String SECOND = "b3712325-47e7-4353-8b63-a92885bb6941";

    private LanceIndex index(LanceIndex.Segment... segments) {
        return new LanceIndex("vec_idx", "IVF_PQ", List.of("embedding"), "COSINE", List.of(segments));
    }

    private LanceAnnQuery select(LanceIndex... indexes) {
        LanceTable table = new LanceTable(4, "catalog", "db", "vectors", List.of(), "s3://bucket/vectors", 5,
                new CloudConfiguration(), List.of(0L, 3L), () -> List.of(indexes));
        return LanceAnnQuery.select(table, "embedding", "COSINE", List.of(1F, 2F), 7);
    }

    @Test
    void indexLookupFailurePreservesOrdinaryScan() {
        LanceTable table = new LanceTable(4, "catalog", "db", "vectors", List.of(), "s3://bucket/vectors", 5,
                new CloudConfiguration(), List.of(0L, 3L), () -> {
                    throw new StarRocksConnectorException("Index metadata unavailable");
                });
        assertNull(LanceAnnQuery.select(table, "embedding", "COSINE", List.of(1F), 7));
    }

    @Test
    void requiresOneMatchingLogicalIndexAndExactDisjointCoverage() {
        var first = new LanceIndex.Segment(FIRST, List.of(0L));
        var second = new LanceIndex.Segment(SECOND, List.of(3L));
        assertEquals(List.of(FIRST, SECOND), select(index(second, first)).segments());
        assertNull(select());
        assertNull(select(index(first)));
        assertNull(select(index(first, second), index(first, second)));
        assertNull(select(index(first, new LanceIndex.Segment(SECOND, List.of(0L, 3L)))));
        assertNull(select(index(first, new LanceIndex.Segment(SECOND, List.of(3L, 4L)))));
        assertNull(select(index(first, new LanceIndex.Segment(FIRST, List.of(3L)))));
        assertNull(select(index(new LanceIndex.Segment("invalid", List.of(0L, 3L)))));
        assertNull(select(index(new LanceIndex.Segment(FIRST, List.of()))));
        assertNull(select(new LanceIndex("vec_idx", "IVF_FLAT", List.of("v"), "COSINE", List.of(first, second))));
        assertNull(select(new LanceIndex("vec_idx", "IVF_FLAT", List.of("embedding"), "L2", List.of(first, second))));
    }
}
