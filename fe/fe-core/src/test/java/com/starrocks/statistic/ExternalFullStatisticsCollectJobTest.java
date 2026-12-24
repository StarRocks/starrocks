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

package com.starrocks.statistic;

import com.google.common.collect.Maps;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.Type;
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.iceberg.Partition;
import com.starrocks.connector.partitiontraits.IcebergPartitionTraits;
import mockit.Mock;
import mockit.MockUp;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;

public class ExternalFullStatisticsCollectJobTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "c1", Types.StringType.get()),
            Types.NestedField.optional(2, "c2", Types.StringType.get()));

    private static Table nativeTable(PartitionSpec spec) {
        return (Table) Proxy.newProxyInstance(Table.class.getClassLoader(), new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "schema":
                            return SCHEMA;
                        case "spec":
                            return spec;
                        case "specs":
                            return Map.of(spec.specId(), spec);
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
    }

    private static List<String> icebergPredicates(PartitionSpec spec, String partitionName) {
        new MockUp<IcebergPartitionTraits>() {
            @Mock
            public List<PartitionInfo> getPartitions(List<String> names) {
                return List.of(new Partition(1L, spec.specId()));
            }
        };
        IcebergTable table = IcebergTable.builder()
                .setId(1)
                .setSrTableName("t1")
                .setCatalogName("cat")
                .setResourceName("res")
                .setCatalogDBName("db1")
                .setCatalogTableName("t1")
                .setFullSchema(List.of(new Column("c1", Type.VARCHAR), new Column("c2", Type.VARCHAR)))
                .setIcebergProperties(Maps.newHashMap())
                .setNativeTable(nativeTable(spec))
                .build();
        ExternalFullStatisticsCollectJob job = new ExternalFullStatisticsCollectJob("cat",
                (Database) null, table, List.of(), List.of("c1"), List.of(Type.VARCHAR),
                StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE, Maps.newHashMap());
        return job.generatePartitionPredicatesForIcebergTable(table, partitionName);
    }

    @Test
    public void testPartitionValueIsEscaped() {
        Assertions.assertEquals(List.of("`c1` = 'a''b'"),
                icebergPredicates(PartitionSpec.builderFor(SCHEMA).identity("c1").build(), "c1=a'b"));
        Assertions.assertEquals(List.of("__iceberg_transform_truncate(`c1`, 3) = 'a''b'"),
                icebergPredicates(PartitionSpec.builderFor(SCHEMA).truncate("c1", 3).build(), "c1_trunc=a'b"));
    }

    // A format v1 table keeps a dropped partition field in the spec as a void one, which partition names leave out.
    @Test
    public void testVoidFieldIsSkipped() {
        Assertions.assertEquals(List.of("`c2` = 'x'"),
                icebergPredicates(PartitionSpec.builderFor(SCHEMA).alwaysNull("c1").identity("c2").build(), "c2=x"));
        Assertions.assertEquals(List.of("`c1` IS NULL"),
                icebergPredicates(PartitionSpec.builderFor(SCHEMA).identity("c1").alwaysNull("c2").build(), "c1=null"));
    }
}
