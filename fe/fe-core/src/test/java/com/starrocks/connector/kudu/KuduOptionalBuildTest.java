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

package com.starrocks.connector.kudu;

import com.starrocks.catalog.Column;
import com.starrocks.connector.ColumnTypeConverter;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.iceberg.IcebergApiConverter;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StructType;
import org.apache.avro.SchemaBuilder;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class KuduOptionalBuildTest {
    // Isolate the whole FE classpath so shared Hive classes cannot resolve kudu-client either.
    private URLClassLoader withoutKudu() throws Exception {
        String classpath = System.getProperty("starrocks.test.class.path",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")));
        List<URL> urls = new ArrayList<>();
        for (String entry : classpath.split(File.pathSeparator)) {
            if (!new File(entry).getName().startsWith("kudu-client-")) {
                urls.add(new File(entry).toURI().toURL());
            }
        }
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        URLClassLoader loader = new URLClassLoader(urls.toArray(new URL[0]), ClassLoader.getPlatformClassLoader()) {
            @Override
            public void close() throws IOException {
                Thread.currentThread().setContextClassLoader(previous);
                super.close();
            }
        };
        Thread.currentThread().setContextClassLoader(loader);
        return loader;
    }

    private Object newConnector(ClassLoader loader, String className, String type, Map<String, String> properties)
            throws Exception {
        Class<?> contextClass = loader.loadClass("com.starrocks.connector.ConnectorContext");
        Object context = contextClass.getConstructor(String.class, String.class, Map.class)
                .newInstance("test_catalog", type, properties);
        return loader.loadClass(className).getConstructor(contextClass).newInstance(context);
    }

    private void assertUnavailable(InvocationTargetException error) {
        assertEquals(StarRocksConnectorException.class.getName(), error.getCause().getClass().getName());
        assertEquals(KuduSupport.UNAVAILABLE_MESSAGE, error.getCause().getMessage());
    }

    private void assertSchemaConversionWithoutClient(String method) throws Exception {
        try (URLClassLoader loader = withoutKudu()) {
            Class<?> conversions = loader.loadClass(SchemaConversions.class.getName());
            assertEquals(IntegerType.INT.toSql(), conversions.getMethod(method).invoke(null));
        }
    }

    @Test
    public void testIcebergSchemaConversionWithoutClient() throws Exception {
        assertSchemaConversionWithoutClient("convertIcebergSchema");
    }

    @Test
    public void testHudiSchemaConversionWithoutClient() throws Exception {
        assertSchemaConversionWithoutClient("convertHudiSchema");
    }

    @Test
    public void testDeltaSchemaConversionWithoutClient() throws Exception {
        assertSchemaConversionWithoutClient("convertDeltaSchema");
    }

    public static class SchemaConversions {
        public static String convertIcebergSchema() {
            Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()));
            List<Column> columns = IcebergApiConverter.toFullSchemas(schema);
            return columns.get(0).getType().toSql();
        }

        public static String convertHudiSchema() {
            org.apache.avro.Schema schema = SchemaBuilder.record("hudi_record").fields().requiredInt("id").endRecord();
            StructType type = (StructType) ColumnTypeConverter.fromHudiType(schema);
            return type.getFields().get(0).getType().toSql();
        }

        public static String convertDeltaSchema() {
            io.delta.kernel.types.StructType schema = new io.delta.kernel.types.StructType()
                    .add("id", io.delta.kernel.types.IntegerType.INTEGER);
            StructType type = (StructType) ColumnTypeConverter.fromDeltaLakeType(schema, "none");
            return type.getFields().get(0).getType().toSql();
        }
    }

    @Test
    public void testClientAvailability() throws Exception {
        assertTrue(KuduSupport.isAvailable());
        try (URLClassLoader loader = withoutKudu()) {
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass("org.apache.kudu.client.KuduClient"));
            Class<?> support = loader.loadClass(KuduSupport.class.getName());
            assertFalse((boolean) support.getMethod("isAvailable").invoke(null));
        }
    }

    @Test
    public void testOptimizerInitializationWithoutClient() throws Exception {
        try (URLClassLoader loader = withoutKudu()) {
            Class<?> tableClass = loader.loadClass("com.starrocks.catalog.Table");
            Object table = loader.loadClass("com.starrocks.catalog.KuduTable").getConstructor().newInstance();
            Class<?> scalarClass = loader.loadClass("com.starrocks.sql.optimizer.operator.scalar.ScalarOperator");
            Class<?> logicalClass = loader.loadClass("com.starrocks.sql.optimizer.operator.logical.LogicalKuduScanOperator");
            Object logical = logicalClass.getConstructor(tableClass, Map.class, Map.class, long.class, scalarClass)
                    .newInstance(table, Map.of(), Map.of(), -1L, null);
            Class<?> physicalClass = loader.loadClass("com.starrocks.sql.optimizer.operator.physical.PhysicalKuduScanOperator");
            assertNotNull(physicalClass.getConstructor(logicalClass).newInstance(logical));
            assertNotNull(loader.loadClass("com.starrocks.sql.optimizer.rule.RuleSet").getConstructor().newInstance());
            assertNotNull(Class.forName("com.starrocks.sql.optimizer.transformer.RelationTransformer", true, loader));
            assertNotNull(Class.forName("com.starrocks.sql.plan.PlanFragmentBuilder$PhysicalPlanTranslator", true, loader));
        }
    }

    @Test
    public void testKuduCatalogWithoutClient() throws Exception {
        try (URLClassLoader loader = withoutKudu()) {
            Object connector = newConnector(loader, KuduConnector.class.getName(), "kudu",
                    Map.of("kudu.catalog.type", "kudu", "kudu.master", "localhost:7051"));
            assertUnavailable(assertThrows(InvocationTargetException.class,
                    () -> connector.getClass().getMethod("getMetadata").invoke(connector)));
            connector.getClass().getMethod("shutdown").invoke(connector);
        }
    }

    @Test
    public void testReplayAndDropKuduCatalogWithoutClient() throws Exception {
        try (URLClassLoader loader = withoutKudu()) {
            Class<?> connectorMgrClass = loader.loadClass("com.starrocks.connector.ConnectorMgr");
            Object connectorMgr = connectorMgrClass.getConstructor().newInstance();
            Class<?> catalogMgrClass = loader.loadClass("com.starrocks.server.CatalogMgr");
            Object catalogMgr = catalogMgrClass.getConstructor(connectorMgrClass).newInstance(connectorMgr);
            Class<?> catalogClass = loader.loadClass("com.starrocks.catalog.Catalog");
            Object catalog = loader.loadClass("com.starrocks.catalog.ExternalCatalog")
                    .getConstructor(long.class, String.class, String.class, Map.class)
                    .newInstance(1L, "saved_kudu", "", Map.of("type", "kudu", "kudu.catalog.type", "kudu"));
            catalogMgrClass.getMethod("replayCreateCatalog", catalogClass).invoke(catalogMgr, catalog);
            assertNotNull(catalogMgrClass.getMethod("getCatalogByName", String.class).invoke(catalogMgr, "saved_kudu"));
            Class<?> dropLogClass = loader.loadClass("com.starrocks.persist.DropCatalogLog");
            Object dropLog = dropLogClass.getConstructor(String.class).newInstance("saved_kudu");
            catalogMgrClass.getMethod("replayDropCatalog", dropLogClass).invoke(catalogMgr, dropLog);
            assertNull(catalogMgrClass.getMethod("getCatalogByName", String.class).invoke(catalogMgr, "saved_kudu"));
        }
    }

    @Test
    public void testHiveKuduTableWithoutClient() throws Exception {
        try (URLClassLoader loader = withoutKudu()) {
            Class<?> converter = loader.loadClass("com.starrocks.connector.hive.HiveMetastoreApiConverter");
            Class<?> tableClass = loader.loadClass("org.apache.hadoop.hive.metastore.api.Table");
            Object table = tableClass.getConstructor().newInstance();
            assertUnavailable(assertThrows(InvocationTargetException.class,
                    () -> converter.getMethod("toKuduTable", tableClass, String.class).invoke(null, table, "hive_catalog")));
        }
    }

    @Test
    public void testUnifiedCatalogWithoutClient() throws Exception {
        try (URLClassLoader loader = withoutKudu()) {
            Object connector = newConnector(loader, "com.starrocks.connector.unified.UnifiedConnector", "unified", Map.of(
                    "unified.metastore.type", "hive", "hive.metastore.uris", "thrift://127.0.0.1:9083"));
            try {
                Object metadata = connector.getClass().getMethod("getMetadata").invoke(connector);
                Class<?> tableClass = loader.loadClass("com.starrocks.catalog.Table");
                Class<?> typeClass = loader.loadClass("com.starrocks.catalog.Table$TableType");
                for (String type : new String[] {"HIVE", "ICEBERG", "HUDI", "DELTALAKE"}) {
                    Object table = tableClass.getConstructor(typeClass).newInstance(typeClass.getField(type).get(null));
                    assertNotNull(metadata.getClass().getMethod("delegateFor", tableClass).invoke(metadata, table));
                }
                Object kudu = tableClass.getConstructor(typeClass).newInstance(typeClass.getField("KUDU").get(null));
                assertUnavailable(assertThrows(InvocationTargetException.class,
                        () -> metadata.getClass().getMethod("delegateFor", tableClass).invoke(metadata, kudu)));
            } finally {
                connector.getClass().getMethod("shutdown").invoke(connector);
            }
        }
    }
}
