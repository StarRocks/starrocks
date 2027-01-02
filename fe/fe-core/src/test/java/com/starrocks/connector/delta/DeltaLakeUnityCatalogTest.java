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

package com.starrocks.connector.delta;

import com.databricks.sdk.WorkspaceClient;
import com.databricks.sdk.service.catalog.CatalogInfo;
import com.databricks.sdk.service.catalog.CatalogsAPI;
import com.databricks.sdk.service.catalog.SchemaInfo;
import com.databricks.sdk.service.catalog.SchemasAPI;
import com.starrocks.connector.HdfsEnvironment;
import com.starrocks.connector.MetastoreType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.starrocks.connector.uc.UnityCatalogMetastore.UC_CATALOG_NAME;
import static com.starrocks.connector.uc.UnityCatalogMetastore.UC_HOST;
import static com.starrocks.connector.uc.UnityCatalogMetastore.UC_TOKEN;

public class DeltaLakeUnityCatalogTest {
    private static Map<String, String> unityProperties() {
        Map<String, String> properties = new HashMap<>();
        properties.put("hive.metastore.type", "unitycatalog");
        properties.put(UC_HOST, "https://unity.example.com");
        properties.put(UC_TOKEN, "fake-unity-token");
        properties.put(UC_CATALOG_NAME, "uc_catalog");
        return properties;
    }

    @Test
    public void testCreateMetastoreFromCatalogProperties() {
        CatalogsAPI catalogs = Mockito.mock(CatalogsAPI.class);
        SchemasAPI schemas = Mockito.mock(SchemasAPI.class);
        Mockito.when(catalogs.get("uc_catalog")).thenReturn(new CatalogInfo().setName("uc_catalog"));
        Mockito.when(schemas.list("uc_catalog")).thenReturn(List.of(new SchemaInfo().setName("sales")));
        try (MockedConstruction<WorkspaceClient> ignored = Mockito.mockConstruction(WorkspaceClient.class,
                (client, context) -> {
                    Mockito.when(client.catalogs()).thenReturn(catalogs);
                    Mockito.when(client.schemas()).thenReturn(schemas);
                })) {
            DeltaLakeInternalMgr manager = new DeltaLakeInternalMgr("delta0", unityProperties(), new HdfsEnvironment());
            Assertions.assertEquals(MetastoreType.UNITYCATALOG, manager.getMetastoreType());
            IDeltaLakeMetastore metastore = manager.createDeltaLakeMetastore();
            Assertions.assertTrue(metastore instanceof HMSBackedDeltaMetastore);
            Assertions.assertEquals("delta0", metastore.getCatalogName());
            Assertions.assertEquals(List.of("sales"), metastore.getAllDatabaseNames());
        }
    }

    @Test
    public void testUnityCatalogNotFound() {
        // An unstubbed call returns null.
        CatalogsAPI catalogs = Mockito.mock(CatalogsAPI.class);
        try (MockedConstruction<WorkspaceClient> ignored = Mockito.mockConstruction(WorkspaceClient.class,
                (client, context) -> Mockito.when(client.catalogs()).thenReturn(catalogs))) {
            DeltaLakeInternalMgr manager = new DeltaLakeInternalMgr("delta0", unityProperties(), new HdfsEnvironment());
            IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    manager::createDeltaLakeMetastore);
            Assertions.assertTrue(e.getMessage().contains("uc_catalog"), e.getMessage());
        }
    }

    @Test
    public void testUnityPropertiesAreRequired() {
        for (String key : List.of(UC_HOST, UC_TOKEN, UC_CATALOG_NAME)) {
            Map<String, String> properties = unityProperties();
            properties.remove(key);
            DeltaLakeInternalMgr manager = new DeltaLakeInternalMgr("delta0", properties, new HdfsEnvironment());
            Assertions.assertThrows(IllegalArgumentException.class, manager::createDeltaLakeMetastore, key);
        }
    }
}
