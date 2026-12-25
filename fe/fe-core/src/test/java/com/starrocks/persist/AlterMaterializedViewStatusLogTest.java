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

import com.google.gson.JsonObject;
import com.starrocks.catalog.mv.ExternalBaseSnapshot;
import com.starrocks.persist.gson.GsonUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

public class AlterMaterializedViewStatusLogTest {

    @Test
    public void testClearVersionMapOfCurrentAndOldEntries() {
        AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(1L, 2L, "INACTIVE", "reason");
        // Every entry written now carries the flag, false included.
        Assertions.assertFalse(log.isClearVersionMap());
        Assertions.assertFalse(log.isClearVersionMapUnset());
        AlterMaterializedViewStatusLog read = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(log),
                AlterMaterializedViewStatusLog.class);
        Assertions.assertFalse(read.isClearVersionMap());
        Assertions.assertFalse(read.isClearVersionMapUnset());

        log.setClearVersionMap(true);
        read = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(log), AlterMaterializedViewStatusLog.class);
        Assertions.assertTrue(read.isClearVersionMap());
        Assertions.assertFalse(read.isClearVersionMapUnset());

        // An entry written by a version that did not journal the clear.
        JsonObject old = GsonUtils.GSON.toJsonTree(log).getAsJsonObject();
        old.remove("clearVersionMap");
        read = GsonUtils.GSON.fromJson(old, AlterMaterializedViewStatusLog.class);
        Assertions.assertFalse(read.isClearVersionMap());
        Assertions.assertTrue(read.isClearVersionMapUnset());
        Assertions.assertEquals("reason", read.getReason());
    }

    @Test
    public void testKeepTaskScheduledOfCurrentAndOldEntries() {
        AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(1L, 2L, "INACTIVE", "reason");
        Assertions.assertFalse(log.isKeepTaskScheduled());
        log.setKeepTaskScheduled(true);
        AlterMaterializedViewStatusLog read = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(log),
                AlterMaterializedViewStatusLog.class);
        Assertions.assertTrue(read.isKeepTaskScheduled());

        // An entry written by a version that did not journal the flag suspends the task on replay, as it did.
        JsonObject old = GsonUtils.GSON.toJsonTree(log).getAsJsonObject();
        old.remove("keepTaskScheduled");
        read = GsonUtils.GSON.fromJson(old, AlterMaterializedViewStatusLog.class);
        Assertions.assertFalse(read.isKeepTaskScheduled());
    }

    @Test
    public void testExternalBaselinesOfCurrentAndOldEntries() {
        ExternalBaseSnapshot baseline = GsonUtils.GSON.fromJson("{\"metadataVersion\":7,\"fingerprint\":\"abc\"}",
                ExternalBaseSnapshot.class);
        AlterMaterializedViewStatusLog log = new AlterMaterializedViewStatusLog(1L, 2L, "ACTIVE", "");
        log.setExternalBaselines(Map.of("t:uuid", baseline));
        AlterMaterializedViewStatusLog read = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(log),
                AlterMaterializedViewStatusLog.class);
        Assertions.assertEquals(7L, read.getExternalBaselines().get("t:uuid").getMetadataVersion());
        Assertions.assertEquals("abc", read.getExternalBaselines().get("t:uuid").getFingerprint());

        // An entry that carries none leaves the MV's baselines to replay as they are.
        JsonObject old = GsonUtils.GSON.toJsonTree(log).getAsJsonObject();
        old.remove("baseTableFingerprints");
        read = GsonUtils.GSON.fromJson(old, AlterMaterializedViewStatusLog.class);
        Assertions.assertNull(read.getExternalBaselines());
    }
}
