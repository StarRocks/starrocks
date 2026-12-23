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

package com.starrocks.connector.uc;

import com.databricks.sdk.WorkspaceClient;
import com.databricks.sdk.core.error.platform.NotFound;
import com.databricks.sdk.service.catalog.SchemaInfo;
import com.databricks.sdk.service.catalog.SchemasAPI;
import com.databricks.sdk.service.catalog.TableInfo;
import com.databricks.sdk.service.catalog.TablesAPI;
import com.starrocks.catalog.Database;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.metastore.MetastoreTable;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

public class UnityCatalogMetastoreTest {
    private static final String LOCATION = "s3://bucket/sales/orders";

    private SchemasAPI schemas;
    private TablesAPI tables;
    private UnityCatalogMetastore metastore;

    @BeforeEach
    public void setUp() {
        schemas = Mockito.mock(SchemasAPI.class);
        tables = Mockito.mock(TablesAPI.class);
        WorkspaceClient client = Mockito.mock(WorkspaceClient.class);
        Mockito.when(client.schemas()).thenReturn(schemas);
        Mockito.when(client.tables()).thenReturn(tables);
        metastore = new UnityCatalogMetastore("sr_catalog", "uc_catalog", client);
    }

    @Test
    public void testCatalogNames() {
        Assertions.assertEquals("sr_catalog", metastore.getCatalogName());
        Assertions.assertEquals("uc_catalog", metastore.getUcCatalogName());
    }

    @Test
    public void testGetAllDatabaseNames() {
        Mockito.when(schemas.list("uc_catalog"))
                .thenReturn(List.of(new SchemaInfo().setName("sales"), new SchemaInfo().setName("hr")));
        Assertions.assertEquals(List.of("sales", "hr"), metastore.getAllDatabaseNames());
    }

    @Test
    public void testGetAllTableNames() {
        Mockito.when(tables.list("uc_catalog", "sales"))
                .thenReturn(List.of(new TableInfo().setName("orders"), new TableInfo().setName("customers")));
        Assertions.assertEquals(List.of("orders", "customers"), metastore.getAllTableNames("sales"));
    }

    @Test
    public void testListNamesWithoutChildren() {
        // The SDK may throw a NullPointerException for a catalog or schema without children.
        Mockito.when(schemas.list("uc_catalog")).thenThrow(new NullPointerException());
        Mockito.when(tables.list("uc_catalog", "empty_db")).thenThrow(new NullPointerException());
        Assertions.assertTrue(metastore.getAllDatabaseNames().isEmpty());
        Assertions.assertTrue(metastore.getAllTableNames("empty_db").isEmpty());
    }

    @Test
    public void testListNamesFailure() {
        Mockito.when(schemas.list("uc_catalog")).thenThrow(new RuntimeException("unauthorized"));
        Mockito.when(tables.list("uc_catalog", "sales")).thenThrow(new RuntimeException("unauthorized"));
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metastore.getAllDatabaseNames());
        Assertions.assertTrue(e.getMessage().contains("uc_catalog"), e.getMessage());
        e = Assertions.assertThrows(StarRocksConnectorException.class, () -> metastore.getAllTableNames("sales"));
        Assertions.assertTrue(e.getMessage().contains("uc_catalog.sales"), e.getMessage());
    }

    @Test
    public void testGetDb() {
        Mockito.when(schemas.get("uc_catalog.sales"))
                .thenReturn(new SchemaInfo().setName("sales").setStorageLocation("s3://bucket/sales"));
        Database db = metastore.getDb("sales");
        Assertions.assertEquals("sales", db.getFullName());
        Assertions.assertEquals("s3://bucket/sales", db.getLocation());
    }

    @Test
    public void testGetDbNotFound() {
        // An unstubbed call returns null.
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metastore.getDb("missing"));
        Assertions.assertTrue(e.getMessage().contains("missing"), e.getMessage());
    }

    @Test
    public void testGetMetastoreTableConvertsCreateTimeToSeconds() {
        Mockito.when(tables.get("uc_catalog.sales.orders"))
                .thenReturn(new TableInfo().setName("orders").setStorageLocation(LOCATION).setCreatedAt(1700000000123L));
        MetastoreTable table = metastore.getMetastoreTable("sales", "orders");
        Assertions.assertEquals("sales", table.getDbName());
        Assertions.assertEquals("orders", table.getTableName());
        Assertions.assertEquals(LOCATION, table.getTableLocation());
        Assertions.assertEquals(1700000000L, table.getCreateTime());
    }

    @Test
    public void testGetMetastoreTableWithoutCreateTime() {
        Mockito.when(tables.get("uc_catalog.sales.orders"))
                .thenReturn(new TableInfo().setName("orders").setStorageLocation(LOCATION));
        Assertions.assertEquals(0L, metastore.getMetastoreTable("sales", "orders").getCreateTime());
    }

    @Test
    public void testGetMetastoreTableNotFound() {
        Mockito.when(tables.get("uc_catalog.sales.dropped")).thenThrow(Mockito.mock(NotFound.class));
        Assertions.assertNull(metastore.getMetastoreTable("sales", "missing"));
        Assertions.assertNull(metastore.getMetastoreTable("sales", "dropped"));
    }

    @Test
    public void testTableLookupFailureIsNotReportedAsMissing() {
        RuntimeException cause = new RuntimeException("invalid access token");
        Mockito.when(tables.get("uc_catalog.sales.orders")).thenThrow(cause);
        StarRocksConnectorException e = Assertions.assertThrows(StarRocksConnectorException.class,
                () -> metastore.getMetastoreTable("sales", "orders"));
        Assertions.assertTrue(e.getMessage().contains("uc_catalog.sales.orders"), e.getMessage());
        Assertions.assertTrue(e.getMessage().contains("invalid access token"), e.getMessage());
        Assertions.assertSame(cause, e.getCause());

        e = Assertions.assertThrows(StarRocksConnectorException.class, () -> metastore.tableExists("sales", "orders"));
        Assertions.assertTrue(e.getMessage().contains("invalid access token"), e.getMessage());
        Assertions.assertSame(cause, e.getCause());
    }

    @Test
    public void testTableExists() {
        Mockito.when(tables.get("uc_catalog.sales.orders")).thenReturn(new TableInfo().setName("orders"));
        Mockito.when(tables.get("uc_catalog.sales.dropped")).thenThrow(Mockito.mock(NotFound.class));
        Assertions.assertTrue(metastore.tableExists("sales", "orders"));
        Assertions.assertFalse(metastore.tableExists("sales", "missing"));
        Assertions.assertFalse(metastore.tableExists("sales", "dropped"));
    }
}
