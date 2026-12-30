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

import com.starrocks.persist.gson.GsonUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class MvIdTest {

    @Test
    public void testToStringAfterDeserialize() {
        String json = GsonUtils.GSON.toJson(new MvId(900001L, 900002L));
        MvId mvId = GsonUtils.GSON.fromJson(json, MvId.class);
        Assertions.assertEquals(new MvId(900001L, 900002L), mvId);
        // the db does not exist, so the name falls back to ids
        Assertions.assertEquals("900001.900002", mvId.toString());
    }
}
