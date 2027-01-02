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

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.util.ArrayList;
import java.util.List;

/** One logical index at a pinned dataset version. Missing coverage cannot authorize an ANN rewrite. */
public record LanceIndex(String name, String type, List<String> columns, String metric, List<Segment> segments) {
    public LanceIndex {
        columns = List.copyOf(columns);
        segments = List.copyOf(segments);
    }

    public record Segment(String uuid, List<Long> fragmentIds) {
        public Segment {
            fragmentIds = List.copyOf(fragmentIds);
        }
    }

    // FE pins Gson 2.8.9, which cannot reflectively deserialize Java records on Java 17.
    static List<LanceIndex> fromJson(String json) {
        List<LanceIndex> indexes = new ArrayList<>();
        for (JsonElement element : JsonParser.parseString(json).getAsJsonArray()) {
            JsonObject obj = element.getAsJsonObject();
            String name = obj.get("name").getAsString();
            String type = obj.get("type").getAsString();
            List<String> columns = new ArrayList<>();
            if (obj.has("columns") && obj.get("columns").isJsonArray()) {
                for (JsonElement col : obj.getAsJsonArray("columns")) {
                    columns.add(col.getAsString());
                }
            }
            String metric = obj.has("metric") && !obj.get("metric").isJsonNull() ? obj.get("metric").getAsString() : "";
            List<Segment> segments = new ArrayList<>();
            if (obj.has("segments") && obj.get("segments").isJsonArray()) {
                for (JsonElement segEl : obj.getAsJsonArray("segments")) {
                    JsonObject segObj = segEl.getAsJsonObject();
                    String uuid = segObj.get("uuid").getAsString();
                    List<Long> fragmentIds = new ArrayList<>();
                    if (segObj.has("fragmentIds") && segObj.get("fragmentIds").isJsonArray()) {
                        for (JsonElement idEl : segObj.getAsJsonArray("fragmentIds")) {
                            fragmentIds.add(idEl.getAsLong());
                        }
                    }
                    segments.add(new Segment(uuid, fragmentIds));
                }
            }
            indexes.add(new LanceIndex(name, type, columns, metric, segments));
        }
        return List.copyOf(indexes);
    }
}
