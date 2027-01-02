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

import com.starrocks.catalog.Column;
import com.starrocks.catalog.LanceTable;
import com.starrocks.connector.ConnectorPartitionTraits;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.statistics.Statistics;
import com.starrocks.type.ArrayType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.starrocks.type.BooleanType.BOOLEAN;
import static com.starrocks.type.DateType.DATETIME;
import static com.starrocks.type.FloatType.DOUBLE;
import static com.starrocks.type.FloatType.FLOAT;
import static com.starrocks.type.IntegerType.BIGINT;
import static com.starrocks.type.IntegerType.INT;
import static com.starrocks.type.IntegerType.SMALLINT;
import static com.starrocks.type.VarbinaryType.VARBINARY;
import static com.starrocks.type.VarcharType.VARCHAR;

public class LanceMetadataTest {

    @Test
    public void testTypeParsing() {
        // Scalar types
        Assertions.assertEquals(BOOLEAN, LanceApiConverter.parseType("boolean"));
        Assertions.assertEquals(INT, LanceApiConverter.parseType("int32"));
        Assertions.assertEquals(BIGINT, LanceApiConverter.parseType("int64"));
        Assertions.assertEquals(FLOAT, LanceApiConverter.parseType("float32"));
        Assertions.assertEquals(DOUBLE, LanceApiConverter.parseType("float64"));
        Assertions.assertEquals(VARCHAR, LanceApiConverter.parseType("string"));
        Assertions.assertEquals(DATETIME, LanceApiConverter.parseType("timestamp[us]"));
        Assertions.assertEquals(DATETIME, LanceApiConverter.parseType("timestamp[us, tz=UTC]"));

        Assertions.assertEquals(SMALLINT, LanceApiConverter.parseType("uint8"));
        Assertions.assertEquals(INT, LanceApiConverter.parseType("uint16"));
        Assertions.assertEquals(BIGINT, LanceApiConverter.parseType("uint32"));
        Assertions.assertEquals(TypeFactory.createUnifiedDecimalType(20, 0), LanceApiConverter.parseType("uint64"));
        Assertions.assertEquals(VARCHAR, LanceApiConverter.parseType("large_string"));
        Assertions.assertEquals(VARCHAR, LanceApiConverter.parseType("large_utf8"));
        Assertions.assertEquals(VARBINARY, LanceApiConverter.parseType("large_binary"));

        // Nested types
        Type arrayType = LanceApiConverter.parseType("list<float32>");
        Assertions.assertTrue(arrayType.isArrayType());
        Assertions.assertEquals(FLOAT, ((ArrayType) arrayType).getItemType());

        Type arrowArrayType = LanceApiConverter.parseType("list<item: int32>");
        Assertions.assertTrue(arrowArrayType.isArrayType());
        Assertions.assertEquals(INT, ((ArrayType) arrowArrayType).getItemType());

        // Vector embeddings as fixed_size_list
        Type vectorType = LanceApiConverter.parseType("fixed_size_list<float32, 128>");
        Assertions.assertTrue(vectorType.isArrayType());
        Assertions.assertEquals(FLOAT, ((ArrayType) vectorType).getItemType());

        Type arrowVectorType = LanceApiConverter.parseType("fixed_size_list<item: float>[128]");
        Assertions.assertTrue(arrowVectorType.isArrayType());
        Assertions.assertEquals(FLOAT, ((ArrayType) arrowVectorType).getItemType());

        Type lanceVectorType = LanceApiConverter.parseType("fixed_size_list:float:128");
        Assertions.assertTrue(lanceVectorType.isArrayType());
        Assertions.assertEquals(FLOAT, ((ArrayType) lanceVectorType).getItemType());

        // Struct types with case preservation
        Type structType = LanceApiConverter.parseType("struct<UserID:int64,embedding:fixed_size_list<float32,512>>");
        Assertions.assertTrue(structType.isStructType());
        com.starrocks.type.StructType sType = (com.starrocks.type.StructType) structType;
        Assertions.assertEquals(2, sType.getFields().size());
        Assertions.assertEquals("UserID", sType.getFields().get(0).getName());
        Assertions.assertEquals("embedding", sType.getFields().get(1).getName());
    }

    @Test
    public void testDirectoryDiscoveryAndSchema() {
        LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
        org.mockito.Mockito.when(directory.listTables("s3://bucket/warehouse", "{}"))
                .thenReturn("[\"users\",\"events\"]");
        org.mockito.Mockito.when(directory.describeTable("s3://bucket/warehouse", "{}", "users"))
                .thenReturn("{\"location\":\"s3://bucket/warehouse/users.lance\",\"version\":7,\"schema\":" + SCHEMA + "}");
        LanceMetadata metadata = new LanceMetadata("lance_catalog", java.util.Map.of(
                "lance.catalog.warehouse", "s3://bucket/warehouse",
                "lance.namespace.root_database", "datasets"), directory);
        Assertions.assertEquals(List.of("datasets"), metadata.listDbNames(null));
        Assertions.assertEquals(List.of("events", "users"), metadata.listTableNames(null, "datasets"));
        Assertions.assertTrue(metadata.listTableNames(null, "missing").isEmpty());
        Assertions.assertNull(metadata.getTable(null, "missing", "users"));
        Assertions.assertNull(metadata.getTable(null, "datasets", "missing"));
        LanceTable users = (LanceTable) metadata.getTable(null, "datasets", "USERS");
        Assertions.assertEquals("lance_catalog", users.getCatalogName());
        Assertions.assertFalse(users.hasFragmentMetadata());
        var expectedCloud = new com.starrocks.thrift.TCloudConfiguration();
        metadata.getCloudConfiguration().toThrift(expectedCloud);
        Assertions.assertEquals(expectedCloud, users.getCloudConfiguration());
        Assertions.assertFalse(users.isMetaLockTarget());
        Assertions.assertEquals("datasets", users.getCatalogDBName());
        Assertions.assertEquals("datasets", users.toThrift(List.of()).getDbName());
        Assertions.assertEquals("s3://bucket/warehouse/users.lance", users.getUri());
        Assertions.assertEquals(BIGINT, users.getColumn("ID").getType());
        Assertions.assertFalse(users.getColumn("ID").isAllowNull());
        Assertions.assertTrue(users.getColumn("label").isAllowNull());
        Assertions.assertTrue(users.isSupported());
        Assertions.assertEquals(users.getId(), metadata.getTable(null, "datasets", "users").getId());
        // Reuse the schema and version for all references within this query.
        org.mockito.Mockito.verify(directory, org.mockito.Mockito.times(1))
                .describeTable("s3://bucket/warehouse", "{}", "users");
    }

    @Test
    public void testQuerySnapshotSurvivesAppendAndRefreshesInNextQuery() {
        LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
        org.mockito.Mockito.when(directory.listTables("/tmp/warehouse", "{}"))
                .thenReturn("[\"Users\",\"events\"]");
        org.mockito.Mockito.when(directory.describeTable("/tmp/warehouse", "{}", "Users"))
                .thenReturn(description(7, "[0,4294967295]"), description(8, "[0,4294967295,9]"));
        java.util.Map<String, String> properties = java.util.Map.of("lance.catalog.warehouse", "/tmp/warehouse");
        LanceMetadata firstQuery = new LanceMetadata("lance", properties, directory);
        LanceTable left = (LanceTable) firstQuery.getTable(null, "default", "users");
        // Model an append with unchanged schema between two sides of a self-join.
        LanceTable right = (LanceTable) firstQuery.getTable(null, "default", "USERS");
        Assertions.assertSame(left, right);
        Assertions.assertEquals(7, left.getDatasetVersion());
        Assertions.assertTrue(left.hasFragmentMetadata());
        Assertions.assertEquals(List.of(0L, 4294967295L), right.getFragmentIds());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> left.getFragmentIds().add(9L));
        Assertions.assertEquals(7, right.toThrift(List.of()).getLanceTable().getLance_dataset_version());
        Assertions.assertNull(firstQuery.getTable(null, "default", "missing"));
        Assertions.assertEquals(List.of("Users", "events"), firstQuery.listTableNames(null, "default"));
        org.mockito.Mockito.verify(directory).listTables("/tmp/warehouse", "{}");
        org.mockito.Mockito.verify(directory).describeTable("/tmp/warehouse", "{}", "Users");

        LanceMetadata nextQuery = new LanceMetadata("lance", properties, directory);
        LanceTable latest = (LanceTable) nextQuery.getTable(null, "default", "users");
        Assertions.assertEquals(8, latest.getDatasetVersion());
        Assertions.assertEquals(List.of(0L, 4294967295L, 9L), latest.getFragmentIds());
        org.mockito.Mockito.verify(directory, org.mockito.Mockito.times(2)).listTables("/tmp/warehouse", "{}");
    }

    @Test
    public void testRowCountsAreBoundToManifestAndNotLimited() {
        LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
        org.mockito.Mockito.when(directory.listTables("/tmp/warehouse", "{}")).thenReturn("[\"Users\"]");
        org.mockito.Mockito.when(directory.describeTable("/tmp/warehouse", "{}", "Users"))
                .thenReturn(description(7, "[0,4]").replace("\"schema\"", "\"fragmentRowCounts\":[0,37],\"schema\""));
        LanceMetadata metadata = new LanceMetadata("lance", Map.of("lance.catalog.warehouse", "/tmp/warehouse"), directory);
        LanceTable table = (LanceTable) metadata.getTable(null, "default", "Users");
        Assertions.assertEquals(List.of(0L, 37L), table.getFragmentRowCounts());
        Assertions.assertEquals(37L, table.getLiveRows().orElseThrow());
        ColumnRefOperator id = new ColumnRefOperator(1, INT, "id", true);
        Statistics stats = metadata.getTableStatistics(null, table, Map.of(id, new Column("id", INT)),
                null, null, 5, null);
        Assertions.assertEquals(37, stats.getOutputRowCount());
        Assertions.assertEquals(Statistics.StatsSource.TABLE_METADATA, stats.getStatsSource());
        Assertions.assertTrue(stats.getColumnStatistics().get(id).isUnknown());
    }

    @Test
    public void testUnknownAndInvalidFragmentRowCounts() {
        LanceTable legacy = table(1, 7, List.of(3L, 9L), null);
        Assertions.assertTrue(legacy.getLiveRows().isEmpty());
        Assertions.assertTrue(table(1, 7, List.of(3L, 9L), List.of(-1L, 12L)).getLiveRows().isEmpty());
        Assertions.assertTrue(table(1, 7, List.of(3L, 9L), List.of(Long.MAX_VALUE, 1L)).getLiveRows().isEmpty());
        Assertions.assertThrows(StarRocksConnectorException.class, () -> table(1, 7, List.of(3L), List.of()));
        Assertions.assertEquals(0, table(1, 7, List.of(), List.of()).getLiveRows().orElseThrow());
    }

    @Test
    public void testAnalyzeUsesStableTableIdentityAndOneLogicalPartition() {
        LanceTable before = table(1, 7, List.of(3L), List.of(5L));
        LanceTable after = table(2, 8, List.of(3L, 9L), List.of(5L, 7L));
        Assertions.assertTrue(before.isAnalyzableExternalTable());
        Assertions.assertTrue(before.getPartitionColumns().isEmpty());
        Assertions.assertTrue(before.getPartitionColumnNames().isEmpty());
        Assertions.assertEquals(before.getUUID(), after.getUUID());
        Assertions.assertEquals(4, before.getUUID().split("\\.").length);
        Assertions.assertFalse(before.getUUID().contains("warehouse"));
        Assertions.assertEquals(List.of("events.1"), ConnectorPartitionTraits.build(after).getPartitionNames());
    }

    private LanceTable table(long id, long version, List<Long> fragments, List<Long> counts) {
        return new LanceTable(id, "lance", "db", "events.1", List.of(new Column("id", INT)),
                "file:///warehouse/events.1.lance", version, new CloudConfiguration(), fragments, counts);
    }

    @Test
    public void testRejectMalformedFragmentsAndRetryWithAnEmptyManifest() {
        for (String invalid : List.of("null", "{}", "[null]", "[-1]", "[1,2,1]", "[\"3\"]", "[1.5]",
                "[9223372036854775808]")) {
            LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
            org.mockito.Mockito.when(directory.listTables("/tmp/warehouse", "{}")).thenReturn("[\"Users\"]");
            org.mockito.Mockito.when(directory.describeTable("/tmp/warehouse", "{}", "Users"))
                    .thenReturn(description(7, invalid), description(8, "[]"));
            LanceMetadata metadata = new LanceMetadata("lance", java.util.Map.of(
                    "lance.catalog.warehouse", "/tmp/warehouse"), directory);
            Assertions.assertThrows(StarRocksConnectorException.class,
                    () -> metadata.getTable(null, "default", "Users"), invalid);
            LanceTable empty = (LanceTable) metadata.getTable(null, "default", "Users");
            Assertions.assertTrue(empty.hasFragmentMetadata());
            Assertions.assertTrue(empty.getFragmentIds().isEmpty());
            Assertions.assertEquals(8, empty.getDatasetVersion());
        }
    }

    @Test
    public void testNameIndexPreservesAmbiguityAndRetriesFailedListing() {
        LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
        org.mockito.Mockito.when(directory.listTables("/tmp/warehouse", "{}"))
                .thenThrow(new com.starrocks.connector.exception.StarRocksConnectorException("Storage access denied"))
                .thenReturn("[\"Users\",\"users\"]");
        LanceMetadata metadata = new LanceMetadata("lance", java.util.Map.of(
                "lance.catalog.warehouse", "/tmp/warehouse"), directory);
        Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                () -> metadata.getTable(null, "default", "users"));
        for (String name : List.of("users", "Users", "USERS")) {
            Exception error = Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                    () -> metadata.getTable(null, "default", name));
            Assertions.assertTrue(error.getMessage().contains("Ambiguous"));
        }
        org.mockito.Mockito.verify(directory, org.mockito.Mockito.times(2)).listTables("/tmp/warehouse", "{}");
        org.mockito.Mockito.verify(directory, org.mockito.Mockito.never())
                .describeTable(org.mockito.Mockito.anyString(), org.mockito.Mockito.anyString(), org.mockito.Mockito.anyString());
    }

    @Test
    public void testConnectorReturnsQueryScopedMetadata() {
        LanceConnector connector = new LanceConnector(new com.starrocks.connector.ConnectorContext(
                "lance", "lance", java.util.Map.of("lance.catalog.warehouse", "/tmp/warehouse")));
        var previous = com.starrocks.qe.ConnectContext.get();
        com.starrocks.qe.ConnectContext.remove();
        try {
            Assertions.assertNotSame(connector.getMetadata(), connector.getMetadata());
        } finally {
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testStatementSnapshotSurvivesMetadataCacheEvictionAndCatalogReplacement() {
        var context = new com.starrocks.qe.ConnectContext();
        context.setQueryId(java.util.UUID.randomUUID());
        var previous = com.starrocks.qe.ConnectContext.get();
        context.setThreadLocalInfo();
        try {
            LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
            org.mockito.Mockito.when(directory.listTables("/tmp/warehouse", "{}"))
                    .thenReturn("[\"Users\"]");
            org.mockito.Mockito.when(directory.describeTable("/tmp/warehouse", "{}", "Users"))
                    .thenReturn(description(7), description(8));
            var properties = java.util.Map.of("lance.catalog.warehouse", "/tmp/warehouse");
            var connector = new LanceConnector(new com.starrocks.connector.ConnectorContext("lance", "lance", properties));
            var pinned = new LanceMetadata("lance", properties, directory);
            context.getOrCreateLanceMetadata("lance", () -> pinned);
            // Mirror MetadataMgr's zero-sized cache and eviction callback.
            var cache = com.google.common.cache.CacheBuilder.newBuilder().maximumSize(0)
                    .removalListener((com.google.common.cache.RemovalNotification<String,
                            com.starrocks.connector.ConnectorMetadata> notification) -> notification.getValue().clear())
                    .build(new com.google.common.cache.CacheLoader<String, com.starrocks.connector.ConnectorMetadata>() {
                        @Override
                        public com.starrocks.connector.ConnectorMetadata load(String key) {
                            return connector.getMetadata();
                        }
                    });
            var first = cache.getUnchecked("lance");
            var left = (LanceTable) first.getTable(context, "default", "users");
            Assertions.assertEquals(0, cache.size());
            var second = cache.getUnchecked("lance");
            var right = (LanceTable) second.getTable(context, "default", "USERS");
            Assertions.assertSame(first, second);
            Assertions.assertSame(left, right);
            Assertions.assertEquals(7, right.getDatasetVersion());
            var replacement = new LanceConnector(new com.starrocks.connector.ConnectorContext("lance", "lance",
                    java.util.Map.of("lance.catalog.warehouse", "/tmp/replaced")));
            Assertions.assertSame(first, replacement.getMetadata());

            context.setQueryId(java.util.UUID.randomUUID());
            var next = context.getOrCreateLanceMetadata("lance", () -> new LanceMetadata("lance", properties, directory));
            Assertions.assertNotSame(first, next);
            Assertions.assertEquals(8, ((LanceTable) next.getTable(context, "default", "users")).getDatasetVersion());
            context.clearLanceQueryMetadata();
            Assertions.assertNotSame(next, connector.getMetadata());
        } finally {
            if (previous == null) {
                com.starrocks.qe.ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testRejectUnpinnedMetadata() {
        for (long version : List.of(0L, -1L)) {
            LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
            org.mockito.Mockito.when(directory.listTables("/tmp/warehouse", "{}"))
                    .thenReturn("[\"Users\"]");
            org.mockito.Mockito.when(directory.describeTable("/tmp/warehouse", "{}", "Users"))
                    .thenReturn(description(version));
            LanceMetadata metadata = new LanceMetadata("lance", java.util.Map.of(
                    "lance.catalog.warehouse", "/tmp/warehouse"), directory);
            Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                    () -> metadata.getTable(null, "default", "users"));
        }
    }

    private static String description(long version) {
        return description(version, null);
    }

    private static String description(long version, String fragmentIds) {
        String fragments = fragmentIds == null ? "" : ",\"fragmentIds\":" + fragmentIds;
        return "{\"location\":\"/tmp/warehouse/Users.lance\",\"version\":" + version + fragments + ",\"schema\":" + SCHEMA + "}";
    }

    private static final String SCHEMA = """
            {"fields":[
              {"name":"ID","nullable":false,"type":{"name":"int","bitWidth":64,"isSigned":true},"children":[]},
              {"name":"label","nullable":true,"type":{"name":"utf8"},"children":[]}
            ]}
            """;

    @Test
    public void testRejectInvalidConfiguration() {
        for (java.util.Map<String, String> properties : List.of(
                java.util.Map.<String, String>of(),
                java.util.Map.of("lance.catalog.type", "rest", "lance.catalog.warehouse", "s3://bucket/root"),
                java.util.Map.of("lance.catalog.warehouse", "relative/path"),
                java.util.Map.of("lance.catalog.warehouse", "s3://bucket/root?sig=secret"),
                java.util.Map.of("lance.catalog.warehouse", "/tmp/data", "lance.namespace.root_database", " "),
                java.util.Map.of("lance.catalog.warehouse", "/tmp/data", "table.rows.schema", "id:int32"))) {
            Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                    () -> new LanceMetadata("lance", properties));
        }
    }

    @Test
    public void testCatalogIdentityAndAzureSasConfiguration() {
        LanceMetadata metadata = new LanceMetadata("azure_lance", java.util.Map.of(
                "lance.catalog.warehouse", "abfss://data@account.dfs.core.windows.net/warehouse",
                "azure.adls2.storage_account", "account", "azure.adls2.sas_token", "sig=test-sas"));
        com.starrocks.thrift.TCloudConfiguration thrift = new com.starrocks.thrift.TCloudConfiguration();
        metadata.getCloudConfiguration().toThrift(thrift);
        Assertions.assertEquals(com.starrocks.thrift.TCloudType.AZURE, thrift.getCloud_type());
        Assertions.assertEquals("sig=test-sas",
                thrift.getCloud_properties().get("fs.azure.sas.fixed.token.account.dfs.core.windows.net"));
    }

    @Test
    public void testStorageErrorsAreNotMissingTables() {
        LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
        org.mockito.Mockito.when(directory.listTables("/tmp/warehouse", "{}"))
                .thenThrow(new com.starrocks.connector.exception.StarRocksConnectorException("Storage access denied"));
        LanceMetadata metadata = new LanceMetadata("lance", java.util.Map.of("lance.catalog.warehouse", "/tmp/warehouse"),
                directory);
        Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                () -> metadata.getTable(null, "default", "rows"));
    }

    @Test
    public void testCompleteSchemaConversion() {
        String schema = """
                {"fields":[
                  {"name":"vector","nullable":true,"type":{"name":"fixedsizelist","listSize":3},"children":[
                    {"name":"item","nullable":true,"type":{"name":"floatingpoint","precision":"SINGLE"}}]},
                  {"name":"price","nullable":true,"type":{"name":"decimal","bitWidth":128,"precision":20,"scale":2}},
                  {"name":"u64","nullable":true,"type":{"name":"int","bitWidth":64,"isSigned":false}},
                  {"name":"ts","nullable":true,"type":{"name":"timestamp","unit":"MICROSECOND","timezone":"UTC"}}
                ]}
                """;
        List<Column> columns = LanceApiConverter.fromSchema(com.google.gson.JsonParser.parseString(schema).getAsJsonObject());
        Assertions.assertEquals(FLOAT, ((ArrayType) columns.get(0).getType()).getItemType());
        Assertions.assertEquals(TypeFactory.createUnifiedDecimalType(20, 2), columns.get(1).getType());
        Assertions.assertEquals(TypeFactory.createUnifiedDecimalType(20, 0), columns.get(2).getType());
        Assertions.assertEquals(DATETIME, columns.get(3).getType());
        Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                () -> LanceApiConverter.fromSchema(com.google.gson.JsonParser.parseString(
                        schema.replace("fixedsizelist", "union")).getAsJsonObject()));
    }

    @Test
    public void testRejectIncompleteCredentialsBeforeFallback() {
        for (java.util.Map<String, String> credentials : List.of(
                java.util.Map.of("aws.s3.access_key", "access"),
                java.util.Map.of("aws.s3.secret_key", "secret"),
                java.util.Map.of("aws.s3.access_key", "access", "aws.s3.secret_key", ""),
                java.util.Map.of("aws.s3.session_token", "session"),
                java.util.Map.of("aws.s3.iam_role_arn", "role"),
                java.util.Map.of("azure.adls2.sas_token", "sig=test"),
                java.util.Map.of("azure.adls2.storage_account", "account", "azure.adls2.oauth2_client_id", "client"),
                java.util.Map.of("azure.blob.shared_key", "key"))) {
            java.util.Map<String, String> properties = new java.util.HashMap<>(credentials);
            properties.put("lance.catalog.warehouse", "s3://bucket/warehouse");
            LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
            Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                    () -> new LanceMetadata("lance", properties, directory));
            org.mockito.Mockito.verifyNoInteractions(directory);
        }
    }

    @Test
    public void testRejectCaseCollidingColumns() {
        for (String duplicate : List.of("ID", "id")) {
            String schema = SCHEMA.replace("label", duplicate);
            LanceDirectoryCatalog directory = org.mockito.Mockito.mock(LanceDirectoryCatalog.class);
            org.mockito.Mockito.when(directory.listTables("/tmp/warehouse", "{}"))
                    .thenReturn("[\"users\"]");
            org.mockito.Mockito.when(directory.describeTable("/tmp/warehouse", "{}", "users"))
                    .thenReturn("{\"location\":\"/tmp/warehouse/users.lance\",\"version\":7,\"schema\":" + schema + "}");
            LanceMetadata metadata = new LanceMetadata("lance", java.util.Map.of(
                    "lance.catalog.warehouse", "/tmp/warehouse"), directory);
            Assertions.assertThrows(com.starrocks.connector.exception.StarRocksConnectorException.class,
                    () -> metadata.getTable(null, "default", "users"));
        }
    }
}
