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

package com.starrocks.persist.image;

import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.persist.proto.GtidGeneratorPB;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.transaction.GtidGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

class GtidGeneratorImageV3Test {
    @TempDir
    Path temporary;

    private static class Generator extends GtidGenerator {
        @Override
        protected long timeGen() {
            return 1_700_000_000_000L;
        }
    }

    @Test
    void restoresLastIssuedGtidLikeJson() throws Exception {
        GlobalStateMgr global = LoadImageTestSupport.global();
        when(global.isLeader()).thenReturn(true);
        for (long sequence : List.of(0L, 123L, GtidGenerator.MAX_SEQUENCE)) {
            long lastGtid = GtidGenerator.getGtid(1_700_000_005_000L) | sequence;
            Generator source = new Generator();
            source.setLastGtid(lastGtid);

            Path file = LoadImageTestSupport.save(temporary, source::save);
            Generator json = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(source), Generator.class);
            Generator v3 = new Generator();
            LoadImageTestSupport.load(file, v3.getImageV3Loaders());
            for (Generator restored : List.of(json, v3)) {
                assertEquals(lastGtid, restored.lastGtid());
                assertTrue(restored.nextGtid() > lastGtid);
            }
            assertEquals(json.lastGtid(), v3.lastGtid());
        }
    }

    @Test
    void missingOptionalBoundPreservesGeneratorState() throws Exception {
        Path file = LoadImageTestSupport.entries(temporary, SectionId.GTID_GENERATOR,
                GtidGeneratorPB.getDefaultInstance(), List.of());
        Generator v3 = new Generator();
        long initial = v3.lastGtid();
        LoadImageTestSupport.load(file, v3.getImageV3Loaders());
        assertEquals(initial, v3.lastGtid());

        long lastGtid = GtidGenerator.getGtid(1_700_000_005_000L) | 123L;
        v3.setLastGtid(lastGtid);
        LoadImageTestSupport.load(file, v3.getImageV3Loaders());
        assertEquals(lastGtid, v3.lastGtid());
    }

    @Test
    void emptyGeneratorRoundTrips() throws Exception {
        Generator source = new Generator();
        Path file = LoadImageTestSupport.save(temporary, source::save);
        Generator restored = new Generator();
        LoadImageTestSupport.load(file, restored.getImageV3Loaders());
        assertEquals(source.lastGtid(), restored.lastGtid());
    }
}
