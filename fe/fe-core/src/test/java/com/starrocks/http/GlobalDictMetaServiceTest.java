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

package com.starrocks.http;

import com.starrocks.server.LocalMetastore;
import mockit.Mock;
import mockit.MockUp;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class GlobalDictMetaServiceTest extends StarRocksHttpTestCase {
    private static final String ENABLE_PATH = "/api/global_dict/table/enable";

    // The forbid flag each call to LocalMetastore.setHasForbiddenGlobalDict was given, in order.
    private final List<Boolean> forbidCalls = new ArrayList<>();

    private void recordForbidCalls() {
        new MockUp<LocalMetastore>() {
            @Mock
            public void setHasForbiddenGlobalDict(String dbName, String tableName, boolean isForbit) {
                Assertions.assertEquals(DB_NAME, dbName);
                Assertions.assertEquals(TABLE_NAME, tableName);
                forbidCalls.add(isForbit);
            }
        };
    }

    private Response postEnable(String enable) throws IOException {
        Request request = new Request.Builder()
                .post(RequestBody.create(new byte[0]))
                .addHeader(AUTH_KEY, rootAuth)
                .url(BASE_URL + ENABLE_PATH + "?db_name=" + DB_NAME + "&table_name=" + TABLE_NAME + "&enable=" + enable)
                .build();
        return networkClient.newCall(request).execute();
    }

    @Test
    public void testEnableTrueAllowsTheGlobalDict() throws IOException {
        recordForbidCalls();
        try (Response response = postEnable("true")) {
            Assertions.assertEquals(200, response.code());
        }
        Assertions.assertEquals(List.of(false), forbidCalls, "enable=true must not forbid the dict");
    }

    @Test
    public void testEnableFalseForbidsTheGlobalDict() throws IOException {
        recordForbidCalls();
        try (Response response = postEnable("FALSE")) {
            Assertions.assertEquals(200, response.code());
        }
        Assertions.assertEquals(List.of(true), forbidCalls, "enable=false must forbid the dict");
    }

    @Test
    public void testInvalidEnableChangesNothing() throws IOException {
        recordForbidCalls();
        try (Response response = postEnable("yes")) {
            Assertions.assertEquals(400, response.code());
        }
        Assertions.assertTrue(forbidCalls.isEmpty());
    }
}
