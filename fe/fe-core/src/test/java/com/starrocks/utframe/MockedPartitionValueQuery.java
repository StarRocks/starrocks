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

package com.starrocks.utframe;

import com.google.common.collect.Lists;
import com.google.gson.reflect.TypeToken;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.qe.SimpleExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.thrift.TResultBatch;
import mockit.Mock;
import mockit.MockUp;

import java.lang.reflect.Type;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Mock the partition value queries of PartitionSelector, which need a backend to run. The predicate replaces the
 * where clause. Like the real `partitions_meta` query, a `partitions_meta` query checks only the first value of a
 * partition. A query on inline values checks each row.
 */
public class MockedPartitionValueQuery extends MockUp<SimpleExecutor> {
    private static final Pattern PARTITIONS_META = Pattern.compile("DB_NAME ='([^']*)' and TABLE_NAME='([^']*)'");
    private static final Pattern VALUE_ROW = Pattern.compile("\\('(\\d+)', '([^']*)'\\)");
    private static final Type VALUES_TYPE = new TypeToken<List<List<String>>>() { }.getType();

    private final Predicate<List<String>> predicate;
    private final List<String> valueQueries = Lists.newArrayList();

    public MockedPartitionValueQuery(Predicate<List<String>> predicate) {
        this.predicate = predicate;
    }

    public List<String> getValueQueries() {
        return valueQueries;
    }

    @Mock
    public List<TResultBatch> executeDQL(String sql) {
        List<String> names = Lists.newArrayList();
        Matcher meta = PARTITIONS_META.matcher(sql);
        if (meta.find()) {
            // A table that is not created yet has no rows in partitions_meta.
            OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore()
                    .getTable(meta.group(1), meta.group(2));
            List<Partition> partitions = table == null ? List.of() : List.copyOf(table.getPartitions());
            for (Partition partition : partitions) {
                ListPartitionInfo partitionInfo = (ListPartitionInfo) table.getPartitionInfo();
                List<List<String>> values = GsonUtils.GSON.fromJson(partitionInfo.getValuesFormat(partition.getId()),
                        VALUES_TYPE);
                if (predicate.test(values.get(0))) {
                    names.add(partition.getName());
                }
            }
        } else {
            valueQueries.add(sql);
            Matcher row = VALUE_ROW.matcher(sql);
            while (row.find()) {
                List<List<String>> values = GsonUtils.GSON.fromJson(row.group(2), VALUES_TYPE);
                if (predicate.test(values.get(0))) {
                    names.add(row.group(1));
                }
            }
        }
        List<ByteBuffer> rows = Lists.newArrayList();
        for (String name : names) {
            String json = "{\"data\": [" + GsonUtils.GSON.toJson(name) + "]}";
            rows.add(ByteBuffer.wrap(json.getBytes(StandardCharsets.UTF_8)));
        }
        TResultBatch batch = new TResultBatch();
        batch.setRows(rows);
        return Lists.newArrayList(batch);
    }
}
