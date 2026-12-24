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
import com.starrocks.connector.PartitionInfo;
import com.starrocks.connector.iceberg.Partition;
import com.starrocks.connector.partitiontraits.IcebergPartitionTraits;
import mockit.Mock;
import mockit.MockUp;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;

import static com.starrocks.type.VarcharType.VARCHAR;

public class ExternalFullStatisticsCollectJobIcebergTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "c1", Types.StringType.get()),
            Types.NestedField.optional(2, "c2", Types.StringType.get()));

    private static IcebergTable table(PartitionSpec spec) {
        new MockUp<IcebergPartitionTraits>() {
            @Mock
            public List<PartitionInfo> getPartitions(List<String> names) {
                return List.of(new Partition(1L, spec.specId()));
            }
        };
        org.apache.iceberg.Table nativeTable = (org.apache.iceberg.Table) Proxy.newProxyInstance(
                IcebergTable.class.getClassLoader(), new Class<?>[] {org.apache.iceberg.Table.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "schema":
                            return SCHEMA;
                        case "spec":
                            return spec;
                        case "specs":
                            return Map.of(spec.specId(), spec);
                        case "toString":
                            return "MockIcebergTable";
                        case "hashCode":
                            return System.identityHashCode(proxy);
                        case "equals":
                            return proxy == args[0];
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
        return IcebergTable.builder()
                .setId(1)
                .setSrTableName("t1")
                .setCatalogName("cat")
                .setResourceName("res")
                .setCatalogDBName("db1")
                .setCatalogTableName("t1")
                .setFullSchema(List.of(new Column("c1", VARCHAR), new Column("c2", VARCHAR)))
                .setIcebergProperties(Maps.newHashMap())
                .setNativeTable(nativeTable)
                .build();
    }

    private static ExternalFullStatisticsCollectJob job(IcebergTable table, String partitionName) {
        return new ExternalFullStatisticsCollectJob("cat", new Database(1, "db1"), table,
                List.of(partitionName), List.of("c1", "c2"), List.of(VARCHAR, VARCHAR),
                StatsConstants.AnalyzeType.FULL, StatsConstants.ScheduleType.ONCE, Maps.newHashMap());
    }

    private static List<String> predicates(PartitionSpec spec, String partitionName) {
        IcebergTable table = table(spec);
        return job(table, partitionName).generatePartitionPredicatesForIcebergTable(table, partitionName);
    }

    @Test
    public void testPartitionValueIsEscaped() {
        Assertions.assertEquals(List.of("`c1` = 'a''b'"),
                predicates(PartitionSpec.builderFor(SCHEMA).identity("c1").build(), "c1=a'b"));
        Assertions.assertEquals(List.of("__iceberg_transform_truncate(`c1`, 3) = 'a''b'"),
                predicates(PartitionSpec.builderFor(SCHEMA).truncate("c1", 3).build(), "c1_trunc=a'b"));
        Assertions.assertEquals(List.of("`c1` = 'C:\\\\tmp\\\\O''Brien'"),
                predicates(PartitionSpec.builderFor(SCHEMA).identity("c1").build(),
                        "c1=C:\\tmp\\O'Brien"));
    }

    // A format v1 table keeps a dropped partition field in the spec as a void one, which partition names leave out.
    @Test
    public void testVoidFieldIsSkipped() {
        Assertions.assertEquals(List.of("`c2` = 'x'"),
                predicates(PartitionSpec.builderFor(SCHEMA).alwaysNull("c1").identity("c2").build(), "c2=x"));
        Assertions.assertEquals(List.of("`c1` IS NULL"),
                predicates(PartitionSpec.builderFor(SCHEMA).identity("c1").alwaysNull("c2").build(), "c1=null"));
    }

    @Test
    public void testPartitionNameLiteralEscapesBackslashAndApostrophe() {
        IcebergTable table = table(PartitionSpec.builderFor(SCHEMA).identity("c1").build());
        String partitionName = "c1=C:\\tmp\\O'Brien";
        ExternalFullStatisticsCollectJob job = job(table, partitionName);
        List<ExternalFullStatisticsCollectJob.CollectTask> tasks = job.buildCollectSQLList(1);
        Assertions.assertEquals(1, tasks.size());
        String sql = tasks.get(0).getSql();
        Assertions.assertTrue(sql.contains("'c1=C:\\\\tmp\\\\O''Brien'"), sql);
        Assertions.assertTrue(sql.contains("`c1` = 'C:\\\\tmp\\\\O''Brien'"), sql);
    }
}
